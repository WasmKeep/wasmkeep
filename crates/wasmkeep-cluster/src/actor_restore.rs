//! Wire format for staged single-actor restores (ADR 0033).
use crate::replication::SegmentId;

/// The first line of a restore request. Its reader is strict: a node
/// refuses and deletes a request under any other header (ADR 0043,
/// section 2).
///
/// The number says what the node that carries it out must do besides: 3 counts
/// the restore in the actor's incarnation ([`crate::incarnation`]) and has the
/// actor wait before it runs again ([`crate::restore_wait`]). A node that does
/// not know the number refuses the request and replaces nothing.
pub const HEADER: &str = "wasmkeep-restore 3";

/// The first line of a request that says which app it was made for
/// ([`Request::app`]): the node looks whether it is still that one.
pub const HEADER_APP: &str = "wasmkeep-restore 4";

/// The first line of a request that says which transaction of the live history it brings back
/// ([`Request::origin`]), beside its app: the node looks whether that is of the history it
/// has. Only in an app that goes by its records (ADR 0068), every node of which reads it.
pub const HEADER_ORIGIN: &str = "wasmkeep-restore 5";

/// The first version whose nodes read a request under [`HEADER_APP`]: major,
/// minor and patch.
const READS_APP: (u32, u32, u32) = (0, 26, 1);

/// Whether a node whose heartbeat says `version` reads a request under
/// [`HEADER_APP`]. One built from this very checkout does, whatever its number,
/// if it is no release: a release says its number alone, and one of the number
/// that this checkout still has may be older. One that does not read it refuses
/// such a request and replaces nothing.
pub fn reads_app(version: &str) -> bool {
    let read = || {
        let mut parts = version.split(['-', '+']).next()?.split('.');
        let mut next = || parts.next()?.parse::<u32>().ok();
        Some((next()?, next()?, next()?))
    };
    let this_build = version == crate::VERSION && version.contains('+');
    this_build || read().is_some_and(|found| found >= READS_APP)
}

/// Validated description of a staged LTX snapshot. No credentials belong here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// Source position or backup run, for operator diagnostics. It begins with [`LIVE`] if
    /// that was the live history.
    pub source: String,
    /// Encoded LTX byte count.
    pub size: u64,
    /// SQLite page size.
    pub page_size: u32,
    /// Verified post-apply checksum.
    pub checksum: u64,
    /// Optional compare-and-replace head.
    pub if_head: Option<SegmentId>,
    /// The app that the actor was read of, by its epoch: another one once the app
    /// was deleted and created again, or restored as a whole. `None`: by a command
    /// that does not say, or beside a node that would not read it.
    pub app: Option<String>,
    /// What was read of the live history, in an app that goes by its records. Written beside
    /// `app` only. `None`: of an archive, or of an app that goes by the listing.
    pub origin: Option<Origin>,
    /// Of an actor of a sharded map: the deploy (`seq` of the app's `current`)
    /// under which the map was held. Every deploy and rollback raises it, so
    /// another one is found out, whether or not it held the map again.
    pub hold: Option<Hold>,
    /// Of `--at`, from the live history: the moment asked for.
    pub moment: Option<Moment>,
}
/// How [`Request::source`] begins if the live history was read.
pub const LIVE: &str = "live ";

/// A transaction of a history: where the chain that was read for a restore ends. A number
/// alone is no such name: two holds can have written one of the same number, of which one is
/// not of the history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Origin {
    /// Its generation and number.
    pub end: SegmentId,
    /// The LTX checksum of the database after it.
    pub checksum: u64,
}
impl Origin {
    fn encode(&self) -> String {
        let Self { end, checksum } = self;
        format!("from {}:{} {checksum:016x}\n", end.generation, end.txid)
    }
    fn decode(line: &str) -> Option<Self> {
        let (end, checksum) = line.strip_prefix("from ")?.split_once(' ')?;
        let (generation, txid) = end.split_once(':')?;
        let origin = Self {
            end: SegmentId {
                generation: generation.parse().ok()?,
                txid: txid.parse().ok()?,
            },
            checksum: u64::from_str_radix(checksum, 16).ok()?,
        };
        // In no other spelling.
        (origin.encode().trim_end() == line).then_some(origin)
    }
}
/// The moment that a restore goes back to, and the last write before it that the
/// bucket had. A write that a witness acknowledged can be of before that moment, and
/// come to the bucket later: the owner looks for one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Moment {
    /// Unix milliseconds.
    pub ms: i64,
    /// What was staged.
    pub last: SegmentId,
}
impl Moment {
    fn encode(&self) -> String {
        let Self { ms, last } = self;
        format!("at {ms} {}:{}\n", last.generation, last.txid)
    }
    fn decode(line: &str) -> Option<Self> {
        let (ms, last) = line.strip_prefix("at ")?.split_once(' ')?;
        let (generation, txid) = last.split_once(':')?;
        Some(Self {
            ms: ms.parse().ok()?,
            last: SegmentId {
                generation: generation.parse().ok()?,
                txid: txid.parse().ok()?,
            },
        })
    }
}
/// What the command saw of a held map, and the node must find again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hold {
    /// `seq` of the app's `current`.
    pub seq: u64,
    /// The changes of the map that the actor had been in, by its own database: a
    /// `repair` changes a map under its hold. One word, compared as it is. `None`:
    /// it could not be read, and the operator accepted old rows.
    pub part: Option<String>,
}
impl Hold {
    fn encode(&self) -> String {
        let part = self.part.as_ref().map(|part| format!(" {part}"));
        format!("hold {}{}\n", self.seq, part.unwrap_or_default())
    }
    fn decode(line: &str) -> Option<Self> {
        let mut words = line.strip_prefix("hold ")?.split(' ');
        let seq = words.next()?.parse().ok()?;
        let part = words.next().map(str::to_owned);
        let whole = words.next().is_none() && part.as_ref().is_none_or(|part| !part.is_empty());
        whole.then_some(Self { seq, part })
    }
}
impl Request {
    /// Stable, bounded text format.
    pub fn encode(&self) -> Vec<u8> {
        let hold = self.hold.as_ref().map(Hold::encode).unwrap_or_default();
        let moment = self.moment.as_ref().map(Moment::encode);
        let (header, app) = match (&self.app, &self.origin) {
            (Some(app), Some(origin)) => (HEADER_ORIGIN, format!("app {app}\n{}", origin.encode())),
            (Some(app), None) => (HEADER_APP, format!("app {app}\n")),
            // Without it a node that goes by the records refuses what is of the live history.
            (None, _) => (HEADER, String::new()),
        };
        format!(
            "{header}\n{}\n{} {} {}\n{}\n{app}{hold}{}",
            self.source,
            self.size,
            self.page_size,
            self.checksum,
            self.if_head
                .map_or_else(|| "-".into(), |p| format!("{}:{}", p.generation, p.txid)),
            moment.unwrap_or_default(),
        )
        .into_bytes()
    }
    /// Reject malformed or oversized requests before reading their staged data.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() > 4096 {
            return None;
        }
        let mut lines = std::str::from_utf8(bytes).ok()?.lines();
        let (names_app, names_origin) = match lines.next()? {
            HEADER => (false, false),
            HEADER_APP => (true, false),
            HEADER_ORIGIN => (true, true),
            _ => return None,
        };
        let source = lines.next()?.to_owned();
        if source.is_empty() {
            return None;
        }
        let mut fields = lines.next()?.split_whitespace();
        let size: u64 = fields.next()?.parse().ok()?;
        if size == 0 {
            return None;
        }
        let page_size: u32 = fields.next()?.parse().ok()?;
        let checksum = fields.next()?.parse().ok()?;
        if fields.next().is_some()
            || !(512..=65536).contains(&page_size)
            || !page_size.is_power_of_two()
        {
            return None;
        }
        let head = lines.next()?;
        let if_head = if head == "-" {
            None
        } else {
            let (generation, txid) = head.split_once(':')?;
            Some(SegmentId {
                generation: generation.parse().ok()?,
                txid: txid.parse().ok()?,
            })
        };
        let app = if names_app {
            let app = lines.next()?.strip_prefix("app ")?;
            let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
            if app.len() != 16 || !app.bytes().all(hex) {
                return None;
            }
            Some(app.to_owned())
        } else {
            None
        };
        let origin = if names_origin {
            Some(Origin::decode(lines.next()?)?)
        } else {
            None
        };
        // Each at most once, in this order.
        let mut more = lines.next();
        let mut hold = None;
        if let Some(line) = more.filter(|line| line.starts_with("hold ")) {
            hold = Some(Hold::decode(line)?);
            more = lines.next();
        }
        let mut moment = None;
        if let Some(line) = more {
            moment = Some(Moment::decode(line)?);
        }
        if lines.next().is_some() {
            return None;
        }
        Some(Self {
            source,
            size,
            page_size,
            checksum,
            if_head,
            app,
            origin,
            hold,
            moment,
        })
    }
}

/// Replay ordering: a repeated restore is fenced, a later restore or delete
/// supersedes it.
///
/// An id is one request, whatever its time: a key written again has a later one.
/// Requests are in the order of their time, then of their id, since some buckets
/// give whole seconds: `marker` only ever moves on in that order, so none that it
/// has passed is carried out again.
pub fn replay(
    marker: Option<&str>,
    replaced: Option<&str>,
    at: u64,
    id: &str,
) -> Option<&'static str> {
    if let Some((time, done)) = marker.and_then(|s| s.split_once(' '))
        && let Ok(time) = time.parse::<u64>()
    {
        if done == id {
            return Some("done");
        }
        if (time, done) > (at, id) {
            return Some("superseded");
        }
    }
    if let Some(rest) = replaced.and_then(|s| s.strip_prefix("delete "))
        && let Some((_, time)) = rest.split_once(' ')
        && time.parse::<u64>().is_ok_and(|time| time >= at)
    {
        return Some("superseded");
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whatever the order in which nodes find some requests, and however often, none
    /// is carried out twice: also of one second, where the bucket's clock has whole
    /// ones, and also if its key was written again and has a later time.
    #[test]
    fn no_order_of_requests_carries_one_out_twice() {
        let requests = [(5, "a"), (5, "b"), (5, "c"), (6, "a2")];
        // Each word of six visits, in base four.
        for word in 0..4_u32.pow(6) {
            let (mut marker, mut done) = (None::<String>, Vec::new());
            for visit in 0..6 {
                let (at, id) = requests[(word / 4_u32.pow(visit) % 4) as usize];
                if replay(marker.as_deref(), None, at, id).is_none() {
                    assert!(!done.contains(&id), "{id} twice: {word}, after {done:?}");
                    done.push(id);
                    marker = Some(format!("{at} {id}"));
                }
            }
        }
        // Written again, by a client that got no answer.
        assert_eq!(replay(Some("5 a"), None, 9, "a"), Some("done"));
    }
    #[test]
    fn a_node_says_by_its_version_whether_it_reads_the_app_of_a_request() {
        // A build of this very checkout, which says so; not the release of its number.
        if crate::VERSION.contains('+') {
            assert!(reads_app(crate::VERSION));
        }
        for (version, reads) in [
            ("0.26.1", true),
            ("0.26.1-rc1", true),
            ("0.27.0", true),
            ("1.0.0+build", true),
            ("0.26.0", false),
            ("0.26.0+0123456789ab", false),
            ("0.25.0", false),
            ("0.19.7", false),
            ("0.26", false),
            ("", false),
            ("next", false),
        ] {
            assert_eq!(reads_app(version), reads, "{version}");
        }
    }
    #[test]
    fn actor_restore_request_roundtrip_and_validation() {
        let request = Request {
            source: "backup run-1 4:8".into(),
            size: 1234,
            page_size: 4096,
            checksum: 123,
            if_head: Some(SegmentId {
                generation: 5,
                txid: 10,
            }),
            app: None,
            origin: None,
            hold: None,
            moment: None,
        };
        assert_eq!(Request::decode(&request.encode()), Some(request.clone()));
        let held = Request {
            hold: Some(Hold {
                seq: 7,
                part: Some("shard:seen=3".into()),
            }),
            ..request.clone()
        };
        let body = String::from_utf8(held.encode()).unwrap();
        assert!(body.ends_with("\n5:10\nhold 7 shard:seen=3\n"), "{body}");
        assert_eq!(Request::decode(body.as_bytes()), Some(held.clone()));
        let last = SegmentId {
            generation: 5,
            txid: 9,
        };
        let moment = Some(Moment { ms: -7, last });
        for hold in [None, held.hold.clone()] {
            let at = Request {
                hold,
                moment,
                ..held.clone()
            };
            let body = String::from_utf8(at.encode()).unwrap();
            assert!(body.ends_with("\nat -7 5:9\n"), "{body}");
            assert_eq!(Request::decode(body.as_bytes()), Some(at));
            for (was, is) in [("at -7 5:9", "at -7 5"), ("5:9\n", "5:9\nhold 7\n")] {
                let other = body.replace(was, is);
                assert!(Request::decode(other.as_bytes()).is_none(), "{other}");
            }
        }
        let unread = Request {
            hold: Some(Hold { seq: 7, part: None }),
            ..held
        };
        assert_eq!(Request::decode(&unread.encode()), Some(unread.clone()));
        for (was, is) in [
            ("hold 7 shard:seen=3", "hold"),
            ("hold 7 shard:seen=3", "hold 7 "),
            ("hold 7 shard:seen=3", "hold 7 a b"),
            ("hold 7", "hold x"),
            ("hold 7", "held 7"),
            ("seen=3\n", "seen=3\nhold 8\n"),
            (HEADER, "wasmkeep-restore 2"),
        ] {
            let other = body.replace(was, is);
            assert!(Request::decode(other.as_bytes()).is_none(), "{other}");
        }
        // The same with the app that it is of: all of it in its order.
        let of_app = Request {
            app: Some("0123456789abcdef".into()),
            moment,
            ..unread
        };
        let body = String::from_utf8(of_app.encode()).unwrap();
        assert!(
            body.starts_with("wasmkeep-restore 4\n")
                && body.ends_with("\n5:10\napp 0123456789abcdef\nhold 7\nat -7 5:9\n"),
            "{body}"
        );
        assert_eq!(Request::decode(body.as_bytes()), Some(of_app.clone()));
        for (was, is) in [
            ("app 0123456789abcdef\n", ""),
            ("app 0123456789abcdef", "app 0123456789ABCDEF"),
            ("app 0123456789abcdef", "app 0123456789abcde"),
            ("app 0123456789abcdef", "app 0123456789abcdef x"),
            (
                "app 0123456789abcdef\nhold 7",
                "hold 7\napp 0123456789abcdef",
            ),
            // A node that reads no `app` must not take it for the form it knows.
            (HEADER_APP, HEADER),
        ] {
            let other = body.replace(was, is);
            assert!(Request::decode(other.as_bytes()).is_none(), "{other}");
        }
        // And with what was read of the live history.
        let from = Request {
            origin: Some(Origin {
                end: last,
                checksum: 0x80ab_cdef_0123_4567,
            }),
            ..of_app
        };
        let body = String::from_utf8(from.encode()).unwrap();
        assert!(
            body.starts_with("wasmkeep-restore 5\n")
                && body.contains("\napp 0123456789abcdef\nfrom 5:9 80abcdef01234567\nhold 7\n"),
            "{body}"
        );
        assert_eq!(Request::decode(body.as_bytes()), Some(from));
        for (was, is) in [
            ("from 5:9 80abcdef01234567\n", ""),
            ("from 5:9 80abcdef01234567", "from 5:9"),
            ("from 5:9 80abcdef01234567", "from 9 80abcdef01234567"),
            ("from 5:9 80abcdef01234567", "from 05:9 80abcdef01234567"),
            ("from 5:9 80abcdef01234567", "from 5:9 80ABCDEF01234567"),
            ("from 5:9 80abcdef01234567", "from 5:9 80abcdef01234567 x"),
            (HEADER_ORIGIN, HEADER_APP),
        ] {
            let other = body.replace(was, is);
            assert!(Request::decode(other.as_bytes()).is_none(), "{other}");
        }
        let mut bad = request.clone();
        bad.page_size = 1000;
        assert!(Request::decode(&bad.encode()).is_none());
        let mut bad = request;
        bad.source = "two\nlines".into();
        assert!(Request::decode(&bad.encode()).is_none());
        assert!(Request::decode(&vec![b'x'; 4097]).is_none());
    }
}
