use super::Zone;
use chrono::{DateTime, Datelike, NaiveDate};

/// Five fields in local time. Each set bit selects its field value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Cron {
    minutes: u64,
    hours: u64,
    bare_hour: bool,
    days: u64,
    months: u64,
    weekdays: u64,
    either: bool,
}

const MONTHS: &[&str] = &[
    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
];
const WEEK: &[&str] = &["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

fn number(s: &str) -> Option<u32> {
    s.bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| s.parse().ok())?
}

fn field(s: &str, min: u32, max: u32, names: &[&str]) -> Option<u64> {
    let value = |s: &str| {
        number(s)
            .or_else(|| {
                names
                    .iter()
                    .position(|n| s.eq_ignore_ascii_case(n))
                    .map(|i| min + i as u32)
            })
            .filter(|n| (min..=max).contains(n))
    };
    let mut bits = 0;
    for part in s.split(',') {
        let (range, step) = match part.split_once('/') {
            Some((range, step)) => (range, number(step).filter(|&n| n > 0)?),
            None => (part, 1),
        };
        let (lo, hi) = if range == "*" {
            (min, max)
        } else if let Some((lo, hi)) = range.split_once('-') {
            let lo = value(lo)?;
            // SUN can close a range such as FRI-SUN as weekday 7.
            let hi = if names == WEEK && lo > 0 && hi.eq_ignore_ascii_case("sun") {
                7
            } else {
                value(hi)?
            };
            (lo, hi)
        } else {
            let lo = value(range)?;
            (lo, if part.contains('/') { max } else { lo })
        };
        if lo > hi {
            return None;
        }
        for n in (lo..=hi).step_by(step as usize) {
            bits |= 1 << n;
        }
    }
    Some(bits)
}

fn includes(mask: u64, n: u32) -> bool {
    mask & (1 << n) != 0
}

impl Cron {
    /// Use cron's union when both day fields are restricted. This keeps
    /// "the first and every Monday" useful even in months starting on a
    /// Tuesday. A bare star leaves the choice to the other field.
    pub fn parse(text: &str) -> Result<Self, &'static str> {
        let mut fields = text.split_ascii_whitespace();
        let mut next = || {
            fields
                .next()
                .ok_or("use five fields: minute hour day month weekday")
        };
        let (m, h, d, mo, w) = (next()?, next()?, next()?, next()?, next()?);
        if fields.next().is_some() {
            return Err("use five fields without seconds: minute hour day month weekday");
        }
        let weekdays = field(w, 0, 7, WEEK).ok_or("use weekday 0-7 or SUN-SAT")?;
        let cron = Self {
            minutes: field(m, 0, 59, &[]).ok_or("use minutes 0-59")?,
            hours: field(h, 0, 23, &[]).ok_or("use hours 0-23")?,
            bare_hour: h == "*",
            days: field(d, 1, 31, &[]).ok_or("use days 1-31")?,
            months: field(mo, 1, 12, MONTHS).ok_or("use months 1-12 or JAN-DEC")?,
            weekdays: (weekdays & 127) | (weekdays >> 7),
            either: d != "*" && w != "*",
        };
        // A restricted weekday can always match. A leap year contains
        // every possible month and day pair.
        if w == "*"
            && !(1..=12).any(|month| {
                includes(cron.months, month)
                    && NaiveDate::from_ymd_opt(2000, month, cron.days.trailing_zeros()).is_some()
            })
        {
            return Err("choose a day that exists in at least one selected month");
        }
        Ok(cron)
    }

    fn matches(&self, date: NaiveDate) -> bool {
        let day = includes(self.days, date.day());
        let weekday = includes(self.weekdays, date.weekday().num_days_from_sunday());
        includes(self.months, date.month())
            && if self.either {
                day || weekday
            } else {
                day && weekday
            }
    }

    // Count skipped dates in [from, end). A full day at a fixed offset
    // needs only the two bit counts. At transitions use the same iterator
    // as search, including the bare hour rule.
    pub(super) fn count(&self, zone: &Zone, from: i64, end: i64) -> i64 {
        if from >= end {
            return 0;
        }
        let (low, high) = zone.bounds_ms();
        let Some(start) = DateTime::from_timestamp_millis(from.saturating_add(low)) else {
            return 0;
        };
        let mut date = start.date_naive();
        let mut n = 0;
        while let Some(midnight) = date.and_hms_opt(0, 0, 0) {
            let first = midnight.and_utc().timestamp_millis();
            if first - high >= end {
                break;
            }
            if self.matches(date) {
                if low == high && first - low >= from && first - low + 86_400_000 <= end {
                    n += i64::from(self.hours.count_ones() * self.minutes.count_ones());
                } else {
                    for hour in values(self.hours, false) {
                        for minute in values(self.minutes, false) {
                            let local = first + i64::from(60 * hour + minute) * 60_000;
                            if local - low < from || local - high >= end {
                                continue;
                            }
                            for utc in self.instants(zone, local) {
                                n += i64::from((from..end).contains(&utc));
                            }
                        }
                    }
                }
            }
            let Some(next) = date.succ_opt() else { break };
            date = next;
        }
        n
    }

    fn instants(&self, zone: &Zone, local: i64) -> impl Iterator<Item = i64> {
        zone.occurrences(local)
            .take(if self.bare_hour { usize::MAX } else { 1 })
    }

    /// First occurrence strictly after the given instant.
    pub fn next(&self, zone: &Zone, after: i64) -> Option<i64> {
        self.search(zone, after, i64::MAX, false)
    }

    /// Last occurrence in (after, through], even if the interval spans years.
    pub fn latest(&self, zone: &Zone, after: i64, through: i64) -> Option<i64> {
        self.search(zone, after, through, true)
    }

    fn search(&self, zone: &Zone, after: i64, through: i64, backwards: bool) -> Option<i64> {
        if after >= through {
            return None;
        }
        // A UTC boundary can fall inside the second copy of a local hour.
        // Bracket it with both offset extremes. Stop as soon as even the
        // most favourable offset cannot improve the answer.
        let (low, high) = zone.bounds_ms();
        let start = if backwards {
            through.checked_add(high)?
        } else {
            after.checked_add(low)?
        };
        let mut date = DateTime::from_timestamp_millis(start)?.date_naive();
        let mut best = None;
        // One Gregorian cycle bounds a search even for a rule that always
        // lands in a gap. Only visit the selected times on matching dates.
        for _ in 0..=146_097 {
            let midnight = date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_millis();
            let beyond = |local: i64, best: Option<i64>| {
                if backwards {
                    local - low <= best.unwrap_or(after)
                } else {
                    local - high > through || best.is_some_and(|b| local - high >= b)
                }
            };
            if beyond(midnight + if backwards { 86_400_000 } else { 0 }, best) {
                break;
            }
            if self.matches(date) {
                for hour in values(self.hours, backwards) {
                    for minute in values(self.minutes, backwards) {
                        let local = midnight + i64::from(60 * hour + minute) * 60_000;
                        if beyond(local, best) {
                            return best;
                        }
                        if (backwards && local > start) || (!backwards && local <= start) {
                            continue;
                        }
                        for utc in self.instants(zone, local) {
                            if utc > after
                                && utc <= through
                                && best.is_none_or(|b| if backwards { utc > b } else { utc < b })
                            {
                                best = Some(utc);
                            }
                        }
                    }
                }
            }
            date = if backwards {
                date.pred_opt()?
            } else {
                date.succ_opt()?
            };
        }
        best
    }
}

fn values(mut bits: u64, backwards: bool) -> impl Iterator<Item = u32> {
    std::iter::from_fn(move || {
        if bits == 0 {
            return None;
        }
        let n = if backwards {
            63 - bits.leading_zeros()
        } else {
            bits.trailing_zeros()
        };
        bits &= !(1 << n);
        Some(n)
    })
}
