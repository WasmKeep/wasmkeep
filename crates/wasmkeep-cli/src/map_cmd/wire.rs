//! A call to the operator of a sharded map and its answer, as every SDK writes and reads
//! them (`crates/wasmkeep-sdk/src/shard/operator-vectors.txt`): numbers as 8 bytes, the
//! highest first, and texts after their length in 4.

/// The body of `check`.
pub(super) fn check(class: &str, map: &str, directory: &str, highest: Option<u64>) -> Vec<u8> {
    let mut out = Vec::new();
    for name in [class, map, directory] {
        out.extend(u32::try_from(name.len()).unwrap_or(u32::MAX).to_be_bytes());
        out.extend(name.as_bytes());
    }
    // One more than the number: 0 says that there is none.
    out.extend(highest.map_or(0, |h| h.saturating_add(1)).to_be_bytes());
    out
}

/// The body of `repair`: `accept` and `again` as an answer gave them, or empty.
pub(super) fn repair(
    (class, map, directory): (&str, &str, &str),
    highest: u64,
    accept: &[u8],
    again: &[u8],
) -> Vec<u8> {
    let mut out = check(class, map, directory, None);
    out.truncate(out.len() - 8);
    out.extend(highest.to_be_bytes());
    for bytes in [accept, again] {
        out.extend(u32::try_from(bytes.len()).unwrap_or(u32::MAX).to_be_bytes());
        out.extend(bytes);
    }
    out
}

/// What an operator answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Answer {
    pub(super) clean: bool,
    /// Each with whether the map is not clean because of it.
    pub(super) lines: Vec<(bool, String)>,
    pub(super) advice: Vec<String>,
    /// `repair` stopped, and did nothing more: rows that the map leaves behind, in
    /// words, a text for each range.
    pub(super) newer: Vec<String>,
    /// Exactly those rows, as `repair` takes them.
    pub(super) accept: Vec<u8>,
    /// Not empty: `repair` has more to do than one call has time for.
    pub(super) again: Vec<u8>,
    /// What it waits for then.
    pub(super) waits: String,
}

impl Answer {
    /// `None`: it is not one. Bytes after the known fields are of a later version.
    pub(super) fn decode(body: &[u8]) -> Option<Self> {
        let mut r = Reader(body);
        let clean = r.number()? == 1;
        // No room is taken for a count before what it counts was read.
        let mut lines = Vec::new();
        for _ in 0..r.number()? {
            lines.push((r.number()? == 1, r.text()?));
        }
        let mut texts = [Vec::new(), Vec::new()];
        for list in &mut texts {
            for _ in 0..r.number()? {
                list.push(r.text()?);
            }
        }
        let [advice, newer] = texts;
        Some(Self {
            clean,
            lines,
            advice,
            newer,
            accept: r.bytes()?.to_vec(),
            again: r.bytes()?.to_vec(),
            waits: r.text()?,
        })
    }
}

struct Reader<'a>(&'a [u8]);
impl Reader<'_> {
    fn take(&mut self, n: usize) -> Option<&[u8]> {
        let (taken, rest) = self.0.split_at_checked(n)?;
        self.0 = rest;
        Some(taken)
    }
    fn number(&mut self) -> Option<u64> {
        Some(u64::from_be_bytes(self.take(8)?.try_into().ok()?))
    }
    fn bytes(&mut self) -> Option<&[u8]> {
        let len = u32::from_be_bytes(self.take(4)?.try_into().ok()?);
        self.take(usize::try_from(len).ok()?)
    }
    fn text(&mut self) -> Option<String> {
        String::from_utf8(self.bytes()?.to_vec()).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_wire_is_the_one_of_every_sdk() {
        let hex = |s: &str| -> Vec<u8> {
            let byte = |i: usize| u8::from_str_radix(&s[i..i + 2], 16).unwrap();
            (0..s.len()).step_by(2).map(byte).collect()
        };
        let list = |s: &str| -> Vec<String> {
            let all = s.split(';').filter(|t| *t != "-");
            all.map(str::to_owned).collect()
        };
        let some = |s: &str| if s == "-" { Vec::new() } else { hex(s) };
        let (mut checks, mut repairs, mut answers) = (0, 0, 0);
        let vectors = include_str!("../../../wasmkeep-sdk/src/shard/operator-vectors.txt");
        for line in vectors.lines().filter(|l| !l.starts_with('#')) {
            let f: Vec<&str> = line.split('|').collect();
            match f[0] {
                "check" => {
                    checks += 1;
                    let ask: Vec<&str> = f[1].split(',').collect();
                    let got = check(ask[0], ask[1], ask[2], ask[3].parse().ok());
                    assert_eq!(got, hex(f[2]), "{line}");
                }
                "repair" => {
                    repairs += 1;
                    let ask: Vec<&str> = f[1].split(',').collect();
                    let highest = ask[3].parse().unwrap();
                    let map = (ask[0], ask[1], ask[2]);
                    let got = repair(map, highest, &some(ask[4]), &some(ask[5]));
                    assert_eq!(got, hex(f[2]), "{line}");
                }
                "answer" => {
                    answers += 1;
                    let blocks = |t: String| match t.strip_prefix('!') {
                        Some(text) => (true, text.to_owned()),
                        None => (false, t),
                    };
                    let want = Answer {
                        clean: f[1] == "clean",
                        lines: list(f[2]).into_iter().map(blocks).collect(),
                        advice: list(f[3]),
                        newer: list(f[4]),
                        accept: some(f[5]),
                        again: some(f[6]),
                        waits: list(f[7]).concat(),
                    };
                    let body = hex(f[8]);
                    assert_eq!(Answer::decode(&body), Some(want), "{line}");
                    assert_eq!(Answer::decode(&body[..20]), None, "{line}");
                }
                _ => {}
            }
        }
        assert!(checks >= 3 && repairs >= 2 && answers >= 5);
        // A count that nothing follows.
        let long = [&1u64.to_be_bytes()[..], &u64::MAX.to_be_bytes()].concat();
        assert_eq!(Answer::decode(&long), None);
    }
}
