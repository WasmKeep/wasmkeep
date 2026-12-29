//! The POSIX rule at the end of a TZif file. Offsets here are seconds
//! east of UTC. The text uses the opposite sign.

use chrono::{DateTime, Datelike, NaiveDate};

#[derive(Debug, Clone, Eq, PartialEq)]
pub(super) struct Rule {
    pub standard: i32,
    pub summer: Option<Summer>,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(super) struct Summer {
    pub offset: i32,
    start: Change,
    end: Change,
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct Change {
    day: Day,
    time: i32,
}

#[derive(Debug, Clone, Eq, PartialEq)]
enum Day {
    Month { month: u32, week: u32, weekday: u32 },
    Julian(u32),
    Ordinal(u32),
}

impl Change {
    fn at(&self, year: i32, before: i32) -> Option<i64> {
        let (base, days) = match self.day {
            Day::Month {
                month,
                week,
                weekday,
            } => {
                let first = NaiveDate::from_ymd_opt(year, month, 1)?;
                let mut days =
                    (weekday + 7 - first.weekday().num_days_from_sunday()) % 7 + 7 * (week - 1);
                // Week five means the last such weekday.
                if first.with_day(days + 1).is_none() {
                    days -= 7;
                }
                (first, days)
            }
            Day::Julian(n) => {
                let first = NaiveDate::from_yo_opt(year, 1)?;
                (first, n - 1 + u32::from(n >= 60 && first.leap_year()))
            }
            Day::Ordinal(n) => (NaiveDate::from_yo_opt(year, 1)?, n),
        };
        Some(
            base.and_hms_opt(0, 0, 0)?.and_utc().timestamp()
                + i64::from(days) * 86400
                + i64::from(self.time - before),
        )
    }
}

impl Rule {
    pub(super) fn offset(&self, utc: i64) -> Option<i32> {
        let Some(summer) = &self.summer else {
            return Some(self.standard);
        };
        let year = DateTime::from_timestamp(utc, 0)?.year();
        // Either change may cross New Year. The latest change wins in
        // either hemisphere. A coincident end and start means all-year DST.
        let mut latest = None;
        for y in year - 2..=year + 1 {
            for (at, start) in [
                (summer.start.at(y, self.standard), true),
                (summer.end.at(y, summer.offset), false),
            ] {
                if let Some(at) = at
                    && at <= utc
                {
                    latest = latest.max(Some((at, start)));
                }
            }
        }
        latest.map(|(_, start)| if start { summer.offset } else { self.standard })
    }

    pub(super) fn parse(text: &str, version: u8) -> Option<Self> {
        let mut p = Parser(text);
        p.name()?;
        let standard = -p.time(24, true)?;
        if p.0.is_empty() {
            return Some(Self {
                standard,
                summer: None,
            });
        }
        p.name()?;
        let offset = if p.0.starts_with(',') {
            standard + 3600
        } else {
            -p.time(24, true)?
        };
        let start = p.change(version)?;
        let end = p.change(version)?;
        p.0.is_empty().then_some(Self {
            standard,
            summer: Some(Summer { offset, start, end }),
        })
    }
}

struct Parser<'a>(&'a str);

impl Parser<'_> {
    fn consume(&mut self, prefix: char) -> bool {
        if let Some(rest) = self.0.strip_prefix(prefix) {
            self.0 = rest;
            true
        } else {
            false
        }
    }

    fn name(&mut self) -> Option<()> {
        let quoted = self.consume('<');
        let n = self
            .0
            .bytes()
            .take_while(|b| {
                b.is_ascii_alphabetic()
                    || quoted && (b.is_ascii_digit() || matches!(b, b'+' | b'-'))
            })
            .count();
        self.0 = &self.0[n..];
        (n >= 3 && (!quoted || self.consume('>'))).then_some(())
    }

    fn number(&mut self, min: u32, max: u32) -> Option<u32> {
        let len = self.0.bytes().take_while(u8::is_ascii_digit).count();
        let n = self.0[..len].parse().ok()?;
        self.0 = &self.0[len..];
        (min..=max).contains(&n).then_some(n)
    }

    fn time(&mut self, max: u32, signed: bool) -> Option<i32> {
        let sign = if signed && self.consume('-') {
            -1
        } else {
            if signed {
                self.consume('+');
            }
            1
        };
        let mut seconds = 3600 * self.number(0, max)?;
        if self.consume(':') {
            seconds += 60 * self.number(0, 59)?;
            if self.consume(':') {
                seconds += self.number(0, 59)?;
            }
        }
        Some(sign * seconds as i32)
    }

    fn change(&mut self, version: u8) -> Option<Change> {
        self.0 = self.0.strip_prefix(',')?;
        let day = if self.consume('M') {
            let month = self.number(1, 12)?;
            self.0 = self.0.strip_prefix('.')?;
            let week = self.number(1, 5)?;
            self.0 = self.0.strip_prefix('.')?;
            Day::Month {
                month,
                week,
                weekday: self.number(0, 6)?,
            }
        } else if self.consume('J') {
            Day::Julian(self.number(1, 365)?)
        } else {
            Day::Ordinal(self.number(0, 365)?)
        };
        let time = if !self.consume('/') {
            7200
        } else if version == b'2' {
            self.time(24, false)?
        } else {
            self.time(167, true)?
        };
        Some(Change { day, time })
    }
}
