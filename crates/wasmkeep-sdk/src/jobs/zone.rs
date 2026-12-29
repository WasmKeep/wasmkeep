//! TZif v2 to v4 (RFC 8536 and 9636). Cron uses Unix time. Refuse
//! leap-second tables and files without a future rule.

use super::posix::Rule;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Zone {
    before: i32,
    changes: Vec<(i64, i32)>,
    future: Rule,
    // Largest first. For the same wall time this puts earlier instants first.
    offsets: Vec<i32>,
}

type Result<T> = std::result::Result<T, &'static str>;

struct Header {
    version: u8,
    ut: usize,
    standard: usize,
    times: usize,
    types: usize,
    names: usize,
}

fn take<'a>(input: &mut &'a [u8], size: usize) -> Result<&'a [u8]> {
    let (data, rest) = input.split_at_checked(size).ok_or("short TZif file")?;
    *input = rest;
    Ok(data)
}

fn bytes<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    take(input, N)?.try_into().map_err(|_| "short TZif field")
}

fn header(input: &mut &[u8]) -> Result<Header> {
    if take(input, 4)? != b"TZif" {
        return Err("expected a TZif file");
    }
    let [version] = bytes(input)?;
    if !matches!(version, b'2'..=b'4') {
        return Err("use TZif version 2, 3 or 4");
    }
    take(input, 15)?;
    let mut count = || bytes(input).map(|b| u32::from_be_bytes(b) as usize);
    let (ut, standard, leaps, times, types, names) =
        (count()?, count()?, count()?, count()?, count()?, count()?);
    if leaps != 0 {
        return Err("use zone data without leap seconds");
    }
    // Bound the counts before any arithmetic, including on wasm32.
    if times > 4096
        || !(1..=256).contains(&types)
        || !(1..=4096).contains(&names)
        || (ut != 0 && ut != types)
        || (standard != 0 && standard != types)
    {
        return Err("invalid or excessive TZif counts");
    }
    Ok(Header {
        version,
        ut,
        standard,
        times,
        types,
        names,
    })
}

impl Zone {
    /// Limit the input at its source too.
    pub const MAX_BYTES: usize = 128 * 1024;

    /// Built in, even where there is no installed zone database.
    pub fn utc() -> Self {
        Self {
            before: 0,
            changes: Vec::new(),
            future: Rule {
                standard: 0,
                summer: None,
            },
            offsets: vec![0],
        }
    }

    /// Parse a complete zone file. Ignore the legacy 32-bit table.
    pub fn from_tzif(mut input: &[u8]) -> Result<Self> {
        if input.len() > Self::MAX_BYTES {
            return Err("TZif file exceeds 128 KiB");
        }
        let old = header(&mut input)?;
        take(
            &mut input,
            old.times * 5 + old.types * 6 + old.names + old.standard + old.ut,
        )?;
        let h = header(&mut input)?;
        if h.version != old.version {
            return Err("inconsistent TZif versions");
        }
        let mut times = take(&mut input, h.times * 8)?;
        let indices = take(&mut input, h.times)?;
        let types = take(&mut input, h.types * 6)?;
        let names = take(&mut input, h.names)?;
        let standard = take(&mut input, h.standard)?;
        let ut = take(&mut input, h.ut)?;
        if standard.iter().any(|&v| v > 1)
            || ut
                .iter()
                .enumerate()
                .any(|(i, &v)| v > standard.get(i).copied().unwrap_or(0))
        {
            return Err("invalid TZif indicators");
        }
        let mut offsets = Vec::with_capacity(h.types + 2);
        for data in types.as_chunks::<6>().0 {
            let mut entry = data.as_slice();
            let offset = i32::from_be_bytes(bytes(&mut entry)?);
            let [dst, name] = bytes(&mut entry)?;
            if !(-89999..=93599).contains(&offset)
                || dst > 1
                || !names
                    .get(usize::from(name)..)
                    .is_some_and(|tail| tail.contains(&0))
            {
                return Err("invalid TZif local time type");
            }
            offsets.push(offset);
        }
        let before = offsets[0];
        let mut changes = Vec::with_capacity(h.times);
        for &index in indices {
            let at = i64::from_be_bytes(bytes(&mut times)?);
            if changes.last().is_some_and(|&(prev, _)| prev >= at) {
                return Err("TZif changes must be in time order");
            }
            let offset = *offsets
                .get(usize::from(index))
                .ok_or("invalid TZif type index")?;
            changes.push((at, offset));
        }
        let future = input
            .strip_prefix(b"\n")
            .and_then(|s| s.strip_suffix(b"\n"))
            .filter(|s| s.len() <= 512)
            .and_then(|s| std::str::from_utf8(s).ok())
            .and_then(|s| Rule::parse(s, h.version))
            .ok_or("missing or unsupported TZif future rule")?;
        if let Some(&(at, offset)) = changes.last()
            && future.offset(at) != Some(offset)
        {
            return Err("TZif future rule disagrees with the last change");
        }
        offsets.push(future.standard);
        if let Some(summer) = &future.summer {
            offsets.push(summer.offset);
        }
        offsets.sort_unstable_by(|a, b| b.cmp(a));
        offsets.dedup();
        Ok(Self {
            before,
            changes,
            future,
            offsets,
        })
    }

    /// Local offset east of UTC, in seconds.
    pub fn offset_seconds(&self, utc_ms: i64) -> Option<i32> {
        let utc = utc_ms.div_euclid(1000);
        let i = self.changes.partition_point(|&(at, _)| at <= utc);
        if i == self.changes.len() {
            self.future.offset(utc)
        } else if i == 0 {
            Some(self.before)
        } else {
            Some(self.changes[i - 1].1)
        }
    }

    pub(super) fn bounds_ms(&self) -> (i64, i64) {
        (
            i64::from(self.offsets[self.offsets.len() - 1]) * 1000,
            i64::from(self.offsets[0]) * 1000,
        )
    }

    // Each distinct offset that round trips gives one instant, earliest first.
    // No offset survives a gap.
    pub(super) fn occurrences(&self, local_ms: i64) -> impl Iterator<Item = i64> {
        self.offsets.iter().filter_map(move |&offset| {
            let utc = local_ms - i64::from(offset) * 1000;
            (self.offset_seconds(utc) == Some(offset)).then_some(utc)
        })
    }
}
