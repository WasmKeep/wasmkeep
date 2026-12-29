//! The two documents that the client reads: a page of a listing, and an error. And the two
//! ways in which S3 writes a time.

use quick_xml::events::Event;

use super::key;

/// One object of a listing, its key without the binding's prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Entry {
    pub(super) key: String,
    pub(super) size: u64,
    pub(super) etag: Option<String>,
    pub(super) modified_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Page {
    pub(super) entries: Vec<Entry>,
    /// Where the next page begins: after this key.
    pub(super) next: Option<String>,
}

/// Calls `leaf` with the path of each element that has no other in it, and its text; and
/// `end` as each element ends. The names are without a namespace.
fn walk(
    xml: &[u8],
    mut leaf: impl FnMut(&[String], &str) -> Result<(), &'static str>,
    mut end: impl FnMut(&[String]) -> Result<(), &'static str>,
) -> Result<(), &'static str> {
    const NOT_XML: &str = "it is not XML";
    let mut reader = quick_xml::Reader::from_reader(xml);
    reader.config_mut().expand_empty_elements = true;
    let (mut path, mut text, mut is_leaf) = (Vec::new(), String::new(), false);
    loop {
        match reader.read_event().map_err(|_| NOT_XML)? {
            Event::Start(start) => {
                // Two documents, both shallow.
                if path.len() == 8 {
                    return Err("it is nested too deeply");
                }
                path.push(String::from_utf8_lossy(start.local_name().as_ref()).into_owned());
                text.clear();
                is_leaf = true;
            }
            Event::End(_) => {
                if is_leaf {
                    leaf(&path, &text)?;
                }
                end(&path)?;
                path.pop();
                is_leaf = false;
            }
            Event::Text(part) => text.push_str(&part.decode().map_err(|_| NOT_XML)?),
            Event::CData(part) => text.push_str(&part.decode().map_err(|_| NOT_XML)?),
            Event::GeneralRef(part) => {
                if let Some(c) = part.resolve_char_ref().map_err(|_| NOT_XML)? {
                    text.push(c);
                } else {
                    let name = part.decode().map_err(|_| NOT_XML)?;
                    let known = quick_xml::escape::resolve_xml_entity(&name);
                    text.push_str(known.ok_or("it has an entity of its own")?);
                }
            }
            // Never there, and the way to make a small document large.
            Event::DocType(_) => return Err("it has a document type"),
            Event::Eof if path.is_empty() => return Ok(()),
            Event::Eof => return Err("it ends early"),
            Event::Empty(_) | Event::Comment(_) | Event::Decl(_) | Event::PI(_) => {}
        }
    }
}

/// Reads a page that was asked for keys that begin with `under` + `prefix`, `limit` at most.
/// `under` is the binding's own prefix, and is taken off.
pub(super) fn page(
    xml: &[u8],
    under: &str,
    prefix: &str,
    limit: usize,
) -> Result<Page, &'static str> {
    /// An entry, while it is read.
    #[derive(Default)]
    struct Open {
        key: Option<String>,
        size: Option<u64>,
        etag: Option<String>,
        modified_ms: Option<u64>,
    }
    // What comes where is not said, so the keys are decoded at the end.
    let (mut open, mut entries) = (Open::default(), Vec::new());
    let (mut root, mut more, mut encoded) = (false, false, false);
    let open = std::cell::RefCell::new(&mut open);
    walk(
        xml,
        |path, text| {
            let path: Vec<&str> = path.iter().map(String::as_str).collect();
            let mut open = open.borrow_mut();
            match path.as_slice() {
                ["ListBucketResult", "IsTruncated"] => {
                    more = match text.trim() {
                        "true" | "1" => true,
                        "false" | "0" => false,
                        _ => return Err("it has an invalid truncation flag"),
                    };
                }
                ["ListBucketResult", "EncodingType"] => {
                    encoded = match text.trim() {
                        "url" => true,
                        "" => false,
                        _ => return Err("it names an unknown key encoding"),
                    };
                }
                ["ListBucketResult", "Contents", "Key"] => open.key = Some(text.to_owned()),
                ["ListBucketResult", "Contents", "Size"] => {
                    open.size = Some(text.parse().map_err(|_| "it has a size that is none")?);
                }
                ["ListBucketResult", "Contents", "ETag"] => open.etag = Some(text.to_owned()),
                ["ListBucketResult", "Contents", "LastModified"] => {
                    open.modified_ms = rfc3339(text);
                }
                _ => {}
            }
            Ok(())
        },
        |path| {
            if path.len() == 3
                && path[0] == "ListBucketResult"
                && matches!(path[1].as_str(), "IsTruncated" | "EncodingType")
            {
                return Err("a listing flag contains another element");
            }
            if path.len() == 1 {
                root = path.iter().any(|name| name == "ListBucketResult");
            }
            if path.len() == 2 && path.iter().any(|name| name == "Contents") {
                let done = std::mem::take(&mut **open.borrow_mut());
                if entries.len() == limit {
                    return Err("it has more keys than were asked for");
                }
                entries.push((
                    done.key.ok_or("it has an object without a key")?,
                    done.size.ok_or("it has an object without a size")?,
                    done.etag,
                    done.modified_ms,
                ));
            }
            Ok(())
        },
    )?;
    if !root {
        return Err("it is no listing");
    }
    let whole = format!("{under}{prefix}");
    let entries = entries
        .into_iter()
        .map(|(key, size, etag, modified_ms)| {
            let key = if encoded {
                key::decode(&key).ok_or("it has a key that does not decode")?
            } else {
                key
            };
            // A server that did not take the prefix would show other people's keys.
            if !key.starts_with(&whole) {
                return Err("it has a key outside of what was asked for");
            }
            Ok(Entry {
                key: key.get(under.len()..).unwrap_or_default().to_owned(),
                size,
                etag,
                modified_ms,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let next = match (more, entries.last()) {
        (false, _) => None,
        (true, Some(last)) => Some(last.key.clone()),
        (true, None) => return Err("it says that there is more, and has nothing"),
    };
    Ok(Page { entries, next })
}

/// An error's document: what it has of these. The rest is empty.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Refusal {
    pub(super) code: String,
    pub(super) message: String,
    /// The object's size, where a range begins behind its end.
    pub(super) size: Option<u64>,
}

pub(super) fn error(xml: &[u8]) -> Refusal {
    let mut read = Refusal::default();
    // What was read before it went wrong is what there is.
    let _ = walk(
        xml,
        |path, text| {
            let path: Vec<&str> = path.iter().map(String::as_str).collect();
            match path.as_slice() {
                ["Error", "Code"] => text.clone_into(&mut read.code),
                ["Error", "Message"] => text.clone_into(&mut read.message),
                ["Error", "ActualObjectSize"] => read.size = text.parse().ok(),
                _ => {}
            }
            Ok(())
        },
        |_| Ok(()),
    );
    read
}

/// Year, month and day of a day since 1970 (Howard Hinnant's `civil_from_days`).
pub(crate) fn civil(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let (era, of_era) = (z / 146_097, z % 146_097);
    let year = (of_era - of_era / 1_460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year + year / 4 - year / 100);
    let month = (5 * of_year + 2) / 153;
    let day = of_year - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    (year + era * 400 + u64::from(month <= 2), month, day)
}

/// Milliseconds since 1970; `None` before it, and for what is no date.
fn since_1970(date: [u64; 3], time: [u64; 3], ms: u64) -> Option<u64> {
    let ([year, month, day], [hour, minute, second]) = (date, time);
    if !(1970..=9999).contains(&year) || hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    // Inside three days of it at most, whatever the length of the months.
    let near = (year - 1970) * 365 + (year - 1969) / 4 + month.checked_sub(1)? * 30 + day;
    let days = (near.saturating_sub(40)..near + 40).find(|d| civil(*d) == (year, month, day))?;
    Some((days * 86_400 + hour * 3_600 + minute * 60 + second) * 1_000 + ms)
}

fn numbers<const N: usize>(text: &str, between: char) -> Option<[u64; N]> {
    let all: Option<Vec<u64>> = text
        .split(between)
        .map(|n| {
            let digits = !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit());
            digits.then(|| n.parse().ok()).flatten()
        })
        .collect();
    all?.try_into().ok()
}

/// `2026-12-26T18:27:25.000Z`, a listing's.
pub(crate) fn rfc3339(text: &str) -> Option<u64> {
    let (date, time) = text.strip_suffix('Z')?.split_once('T')?;
    let (time, fraction) = time.split_once('.').unwrap_or((time, ""));
    if !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let ms: String = fraction.chars().chain("000".chars()).take(3).collect();
    since_1970(numbers(date, '-')?, numbers(time, ':')?, ms.parse().ok()?)
}

/// `Fri, 24 May 2013 00:00:00 GMT`, a header's.
pub(super) fn http_date(text: &str) -> Option<u64> {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let words: Vec<&str> = text.split_once(", ")?.1.split(' ').collect();
    let [day, month, year, time, "GMT"] = words.as_slice() else {
        return None;
    };
    let month = MONTHS.iter().position(|name| name == month)? + 1;
    let ([day], [year]) = (numbers(day, ' ')?, numbers(year, ' ')?);
    let month = u64::try_from(month).ok()?;
    since_1970([year, month, day], numbers(time, ':')?, 0)
}
