//! Wire format for staged single-actor restores (ADR 0033).
use crate::replication::SegmentId;

/// The first line of a restore request. Its reader is strict: a node
/// refuses and deletes a request under any other header (ADR 0043,
/// section 2).
///
/// Every version has the same fields, but for [`Request::hold`] and
/// [`Request::moment`], which only version 3 has. The number says what the node that carries it out must do
/// besides:
///
/// - 2: count the restore in the actor's incarnation
///   ([`crate::incarnation`]). A node before 0.18 would not.
/// - 3: have the actor wait before it runs again ([`crate::restore_wait`]).
///   A node before 0.19 would not.
///
/// A node that does not know the number refuses the request and replaces
/// nothing.
pub const HEADER: &str = "wasmkeep-restore 3";

/// The headers of requests written before 0.19 and before 0.18. None is carried out:
/// their command looks for the outcome where it is no longer written. It is told so in
/// a key that it does read.
pub const EARLIER_HEADERS: [&str; 2] = ["wasmkeep-restore 2", "wasmkeep-restore 1"];

/// The capability words every node of the app must announce before a
/// request is written, and before one is carried out.
pub const NEEDS: [&str; 5] = [
    "actor-restore",
    "blobs",
    crate::incarnation::WORD,
    crate::restore_wait::WORD,
    crate::restore_state::WORD,
];

/// Validated description of a staged LTX snapshot. No credentials belong here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// Source position or backup run, for operator diagnostics.
    pub source: String,
    /// Encoded LTX byte count.
    pub size: u64,
    /// SQLite page size.
    pub page_size: u32,
    /// Verified post-apply checksum.
    pub checksum: u64,
    /// Optional compare-and-replace head.
    pub if_head: Option<SegmentId>,
    /// Of an actor of a sharded map: the deploy (`seq` of the app's `current`)
    /// under which the map was held. Every deploy and rollback raises it, so
    /// another one is found out, whether or not it held the map again.
    pub hold: Option<Hold>,
    /// Of `--at`, from the live history: the moment asked for.
    pub moment: Option<Moment>,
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
    /// Whether `bytes` are a request of a command before 0.19.
    pub fn is_earlier(bytes: &[u8]) -> bool {
        let header = bytes.split(|b| *b == b'\n').next();
        EARLIER_HEADERS.iter().any(|h| Some(h.as_bytes()) == header)
    }
    /// Stable, bounded text format.
    pub fn encode(&self) -> Vec<u8> {
        let hold = self.hold.as_ref().map(Hold::encode).unwrap_or_default();
        let moment = self.moment.as_ref().map(Moment::encode);
        format!(
            "{HEADER}\n{}\n{} {} {}\n{}\n{hold}{}",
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
        let header = lines.next()?;
        if header != HEADER {
            return None;
        }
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
        // Each at most once, in this order.
        let mut more = lines.next();
        if more.is_some() && header != HEADER {
            return None;
        }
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
        assert_eq!(Request::decode(&unread.encode()), Some(unread));
        for (was, is) in [
            ("hold 7 shard:seen=3", "hold"),
            ("hold 7 shard:seen=3", "hold 7 "),
            ("hold 7 shard:seen=3", "hold 7 a b"),
            ("hold 7", "hold x"),
            ("hold 7", "held 7"),
            ("seen=3\n", "seen=3\nhold 8\n"),
            // Before version 3 there is no such line.
            (HEADER, EARLIER_HEADERS[0]),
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
