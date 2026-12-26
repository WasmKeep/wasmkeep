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

/// What an operator answers to `check`; what follows is a repair's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Answer {
    pub(super) clean: bool,
    /// Each with whether the map is not clean because of it.
    pub(super) lines: Vec<(bool, String)>,
    pub(super) advice: Vec<String>,
}

impl Answer {
    /// `None`: it is not one. Bytes after what is read are of a repair, or a later version.
    pub(super) fn decode(body: &[u8]) -> Option<Self> {
        let mut r = Reader(body);
        let clean = r.number()? == 1;
        // No room is taken for a count before what it counts was read.
        let mut lines = Vec::new();
        for _ in 0..r.number()? {
            lines.push((r.number()? == 1, r.text()?));
        }
        let mut advice = Vec::new();
        for _ in 0..r.number()? {
            advice.push(r.text()?);
        }
        Some(Self {
            clean,
            lines,
            advice,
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
    fn text(&mut self) -> Option<String> {
        let len = u32::from_be_bytes(self.take(4)?.try_into().ok()?);
        String::from_utf8(self.take(usize::try_from(len).ok()?)?.to_vec()).ok()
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
        let (mut checks, mut answers) = (0, 0);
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
                    };
                    let body = hex(f[8]);
                    assert_eq!(Answer::decode(&body), Some(want), "{line}");
                    assert_eq!(Answer::decode(&body[..20]), None, "{line}");
                }
                _ => {}
            }
        }
        assert!(checks >= 3 && answers >= 5, "{checks} {answers}");
        // A count that nothing follows.
        let long = [&1u64.to_be_bytes()[..], &u64::MAX.to_be_bytes()].concat();
        assert_eq!(Answer::decode(&long), None);
    }
}
