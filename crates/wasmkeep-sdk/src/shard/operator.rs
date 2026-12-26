//! The operator of a sharded map (ADR 0049, section 9; ADR 0058, section 5): one
//! class that checks and repairs, for every language. [`MapOperator`] runs
//! [`Admin`]; [`Operator`] calls it, as the client of each SDK does.
//!
//! One actor for each map, `operator/<map>`, so that two repairs of a map run one
//! after the other. It keeps nothing and sets no alarm: rows leave service only in a
//! call that somebody makes, while the map is held. A repair that takes longer than a
//! call answers `again` and what it waits for; lost in the middle, it is called again.
//!
//! The bodies are framed as those of the shards, and specified by
//! `operator-vectors.txt`. Bytes after the known fields are ignored.
use super::newer::{self, How, Newer};
use super::repair::End;
use super::*;
#[cfg(feature = "actor")]
use crate::http::{self, IncomingRequest, Method, ResponseOutparam};
use crate::wire::{Reader, Writer};

const PREFIX: &str = "/wasmkeep-map-operator/v1/";
/// The class's configuration value that names the classes which may call, separated
/// by commas or spaces. Without it, every actor of the app may, and the app's front.
/// With it the front may only if `_front` is named. Nobody from outside ever may.
pub const CALLERS_VAR: &str = "OPERATOR_CALLERS";

/// The operator's class: `wasmkeep_sdk::export!(MapOperator)`, deployed as `operator`.
#[cfg(feature = "actor")]
#[derive(Debug)]
pub struct MapOperator;
#[cfg(feature = "actor")]
impl crate::Actor for MapOperator {}
#[cfg(feature = "actor")]
impl http::Guest for MapOperator {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let (status, body) = match serve(&request) {
            Ok(body) => (200, body),
            Err((status, text)) => (status, format!("{text}\n").into_bytes()),
        };
        let kind = if status == 200 {
            "application/octet-stream"
        } else {
            "text/plain"
        };
        http::respond(out, status, kind, &body);
    }
}
type Refusal = (u16, String);
#[cfg(feature = "actor")]
fn serve(request: &IncomingRequest) -> Result<Vec<u8>, Refusal> {
    let caller = wire::caller(request).unwrap_or_default();
    let allowed = crate::env::get(CALLERS_VAR);
    if !may_call(&caller, allowed.as_deref()) {
        return Err((403, refused(&caller)));
    }
    if !matches!(request.method(), Method::Post) {
        return Err((405, "use POST".into()));
    }
    let path = request.path_with_query().unwrap_or_default();
    let op = path.strip_prefix(PREFIX);
    let op = op.ok_or_else(|| (404, "not a call of a map's operator".to_owned()))?;
    let body = http::read_body(request, 4 << 20);
    let body = body.ok_or_else(|| (413, "body too large".to_owned()))?;
    let ask = Ask::decode(op, &body).ok_or_else(|| (400, format!("not a {op} request")))?;
    let me = crate::actors::self_address();
    if ask.map != me.name {
        let text = format!("this is the operator of {}, not of {}", me.name, ask.map);
        return Err((400, text));
    }
    eprintln!("map {} {op} asked by {caller}", ask.map);
    let answer = answer(&ask).map_err(|e| (status_of(&e), e.to_string()))?;
    Ok(answer.encode())
}
/// Whether that caller (`tenant/class/name`) may: `allowed` as [`CALLERS_VAR`] has it.
fn may_call(caller: &str, allowed: Option<&str>) -> bool {
    let Some(class) = caller.split('/').nth(1) else {
        return false;
    };
    let names = |v: &str| {
        let all = v.split([',', ' ']).filter(|c| !c.is_empty());
        all.map(str::to_owned).collect::<Vec<_>>()
    };
    allowed.is_none_or(|v| names(v).iter().any(|c| c == class))
}
/// What a caller that may not call is told: with [`CALLERS_VAR`] set, the word to add. A
/// `wasmkeep` command calls as `_command`.
fn refused(caller: &str) -> String {
    match caller.split('/').nth(1) {
        Some(class) => format!(
            "`{class}` may not call the operator: {CALLERS_VAR}, in the configuration of the \
             operator's class, names who may. Add `{class}` there, and deploy"
        ),
        None => "only actors of the app may call the operator of a map".into(),
    }
}
fn status_of(e: &Error) -> u16 {
    match e {
        Error::Invalid(_) => 400,
        Error::Forbidden(_) => 403,
        Error::Refused(_) | Error::Busy(_) | Error::Conflict(_) | Error::Newer(..) => 409,
        Error::NotBuilt(_) | Error::Closed => 503,
        Error::Storage(_) | Error::Call(_) => 502,
    }
}
fn answer(ask: &Ask) -> Result<Answer, Error> {
    let admin = Admin::new(&ask.class, &ask.map).with_directory_class(&ask.directory);
    let of = |report: &Report| Answer {
        clean: report.clean(),
        lines: report.lines.iter().map(Finding::of).collect(),
        advice: admin.advice(report),
        ..Answer::default()
    };
    match &ask.what {
        // It has read nothing, so nothing is clean.
        What::About => Ok(Answer {
            advice: vec!["This is the operator of the map. It has checked nothing yet.".into()],
            ..Answer::default()
        }),
        What::Check { highest } => admin.check(*highest).map(|r| of(&r)),
        What::Repair {
            highest,
            accept,
            again,
        } => {
            let bad = |what: &str| Error::Invalid(format!("{what} is not what an operator gave"));
            let accepted = newer::from_value(accept).ok_or_else(|| bad("accept"))?;
            // One byte before the mark, so that it is never empty.
            let after = match again.split_first() {
                None => &[][..],
                Some((1, mark)) => mark,
                Some(_) => return Err(bad("again")),
            };
            match admin.repair_part(*highest, &accepted, after) {
                Ok(End::Done(report)) => Ok(of(&report)),
                Ok(End::Again { after, waits }) => Ok(Answer {
                    again: [&[1], &after[..]].concat(),
                    waits,
                    ..Answer::default()
                }),
                Err(Error::Newer(list, first)) => Ok(Answer {
                    advice: first.into_iter().collect(),
                    newer: list.iter().map(told).collect(),
                    accept: newer::to_value(&list),
                    ..Answer::default()
                }),
                Err(e) => Err(e),
            }
        }
        What::ClearAside {
            highest,
            shard,
            lo,
            how,
        } => {
            admin.clear_aside(*highest, *shard, *lo, how.clone())?;
            admin.check(Some(*highest)).map(|r| of(&r))
        }
    }
}
/// A range of the list in words, then its keys, one for a line.
fn told(n: &Newer) -> String {
    let mut out = n.to_string();
    for k in &n.keys {
        let key = String::from_utf8_lossy(&k.key).escape_debug().to_string();
        let there = match (k.how, k.there) {
            (How::Other, _) => "the same version with another value".to_owned(),
            (_, Some(v)) => format!("version {v}"),
            _ => "not there".to_owned(),
        };
        out.push_str(&format!(
            "\n  {key}: version {} on shard {}, {there} on shard {}",
            k.here, n.shard, n.named
        ));
    }
    let more = (n.gone + n.older + n.other).saturating_sub(n.keys.len() as u64);
    if more > 0 {
        out.push_str(&format!("\n  and {more} more"));
    }
    out
}

/// A call to the operator.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Ask {
    class: String,
    map: String,
    directory: String,
    what: What,
}
#[derive(Debug, Clone, PartialEq, Eq)]
enum What {
    /// Nothing but whether it is there.
    About,
    Check {
        highest: Option<u64>,
    },
    Repair {
        highest: u64,
        accept: Vec<u8>,
        again: Vec<u8>,
    },
    ClearAside {
        highest: u64,
        shard: u64,
        lo: u64,
        how: AsideHow,
    },
}
impl Ask {
    fn op(&self) -> &'static str {
        match self.what {
            What::About => "about",
            What::Check { .. } => "check",
            What::Repair { .. } => "repair",
            What::ClearAside { .. } => "clear-aside",
        }
    }
    fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        for name in [&self.class, &self.map, &self.directory] {
            w.bytes(name.as_bytes());
        }
        match &self.what {
            What::About => {}
            What::Check { highest } => {
                w.u64(highest.map_or(0, |h| h.saturating_add(1)));
            }
            What::Repair {
                highest,
                accept,
                again,
            } => {
                w.u64(*highest).bytes(accept).bytes(again);
            }
            What::ClearAside {
                highest,
                shard,
                lo,
                how,
            } => {
                w.u64(*highest).u64(*shard).u64(*lo);
                match how {
                    AsideHow::Reopen => w.u64(0),
                    AsideHow::Drop { rows, of } => w.u64(1).u64(*rows).bytes(of.as_bytes()),
                };
            }
        }
        w.finish()
    }
    fn decode(op: &str, body: &[u8]) -> Option<Self> {
        let mut r = Reader::new(body);
        let (class, map, directory) = (text(&mut r)?, text(&mut r)?, text(&mut r)?);
        let what = match op {
            "about" => What::About,
            "check" => What::Check {
                highest: r.u64()?.checked_sub(1),
            },
            "repair" => What::Repair {
                highest: r.u64()?,
                accept: r.bytes()?.to_vec(),
                again: r.bytes()?.to_vec(),
            },
            "clear-aside" => What::ClearAside {
                highest: r.u64()?,
                shard: r.u64()?,
                lo: r.u64()?,
                how: match r.u64()? {
                    0 => AsideHow::Reopen,
                    1 => AsideHow::Drop {
                        rows: r.u64()?,
                        of: text(&mut r)?,
                    },
                    _ => return None,
                },
            },
            _ => return None,
        };
        Some(Self {
            class,
            map,
            directory,
            what,
        })
    }
}
fn text(r: &mut Reader<'_>) -> Option<String> {
    String::from_utf8(r.bytes()?.to_vec()).ok()
}
/// A line of a report. Its first word says of which kind it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Finding {
    pub text: String,
    /// Whether the map is not clean because of it.
    pub blocks: bool,
}
impl Finding {
    fn of(line: &Line) -> Self {
        Self {
            text: line.to_string(),
            blocks: line.blocks(),
        }
    }
}
/// What the operator answers.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct Answer {
    /// Nothing is left to do, but to lift the hold. Never with rows in `newer`.
    pub clean: bool,
    pub lines: Vec<Finding>,
    /// What to do next, in words.
    pub advice: Vec<String>,
    /// `repair` stopped, and did nothing more: rows that the map leaves behind, one
    /// text for a range, with the first of its keys. Export and compare them, then
    /// call `repair` with `accept`.
    pub newer: Vec<String>,
    /// Exactly those rows, as `repair` takes them.
    pub accept: Vec<u8>,
    /// Not empty: `repair` has more to do than one call has time for. Keep the map
    /// held, and call it with this.
    pub again: Vec<u8>,
    /// What it waits for then.
    pub waits: String,
}
impl Answer {
    fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(u64::from(self.clean)).u64(self.lines.len() as u64);
        for l in &self.lines {
            w.u64(u64::from(l.blocks)).bytes(l.text.as_bytes());
        }
        for texts in [&self.advice, &self.newer] {
            w.u64(texts.len() as u64);
            for t in texts {
                w.bytes(t.as_bytes());
            }
        }
        w.bytes(&self.accept).bytes(&self.again);
        w.bytes(self.waits.as_bytes());
        w.finish()
    }
    fn decode(body: &[u8]) -> Option<Self> {
        let mut r = Reader::new(body);
        let clean = r.u64()? == 1;
        let mut lines = Vec::new();
        for _ in 0..r.u64()? {
            lines.push(Finding {
                blocks: r.u64()? == 1,
                text: text(&mut r)?,
            });
        }
        let texts = |r: &mut Reader<'_>| {
            let n = r.u64()?;
            (0..n).map(|_| text(r)).collect::<Option<Vec<_>>>()
        };
        Some(Self {
            clean,
            lines,
            advice: texts(&mut r)?,
            newer: texts(&mut r)?,
            accept: r.bytes()?.to_vec(),
            again: r.bytes()?.to_vec(),
            waits: text(&mut r)?,
        })
    }
}

/// Why nobody could repair this map: it has no operator. `None` if it has one, or if
/// that is not known.
pub(crate) fn missing(names: &Names) -> Option<String> {
    let to = names.operator();
    let r = crate::actors::Request {
        method: "POST".into(),
        path: format!("{PREFIX}about"),
        headers: Vec::new(),
        body: Operator::of(names).ask(What::About).encode(),
    };
    match crate::actors::call(&to, &r) {
        Err(crate::actors::CallError::InvalidAddress(_)) => Some(no_operator(names)),
        _ => None,
    }
}
fn no_operator(names: &Names) -> String {
    format!(
        "the map {} has no operator, which checks and repairs it after a restore: deploy \
         map-operator.wasm of the release as class operator",
        names.map()
    )
}
/// Calls the operator of a map. Expose it only behind the app's own access rule.
#[derive(Debug, Clone)]
pub struct Operator {
    names: Names,
}
impl Operator {
    /// Of the map `map` of the shard class `class`.
    pub fn new(class: &str, map: &str) -> Self {
        Self {
            names: Names::new(class, map),
        }
    }
    fn of(names: &Names) -> Self {
        Self {
            names: names.clone(),
        }
    }
    /// The class of the map's directory, `directory` if nothing is said.
    pub fn with_directory_class(mut self, class: &str) -> Self {
        self.names = self.names.with_directory_class(class);
        self
    }
    fn ask(&self, what: What) -> Ask {
        Ask {
            class: self.names.class.clone(),
            map: self.names.map.clone(),
            directory: self.names.directory_class.clone(),
            what,
        }
    }
    fn send(&self, what: What) -> Result<Answer, Error> {
        self.names.validate()?;
        let ask = self.ask(what);
        let to = self.names.operator();
        let path = format!("{PREFIX}{}", ask.op());
        let r = crate::actors::Request {
            method: "POST".into(),
            path,
            headers: Vec::new(),
            body: ask.encode(),
        };
        let r = match crate::actors::call(&to, &r) {
            Err(crate::actors::CallError::InvalidAddress(_)) => {
                return Err(Error::Refused(no_operator(&self.names)));
            }
            Err(e) => return Err(Error::Call(wire::call_failed(&to, e))),
            Ok(r) => wire::known(&to, r).map_err(Error::Call)?,
        };
        let body = String::from_utf8_lossy(&r.body).trim().to_owned();
        match r.status {
            200 => Answer::decode(&r.body).ok_or_else(invalid),
            503 => Err(Error::NotBuilt(body)),
            s => Err(answer_error(s, &r.body)),
        }
    }
    /// Reads every part of the map, and says what is wrong and what to do about it:
    /// after a restore, with the map held. `highest` is the highest shard number that
    /// `wasmkeep actor list --map` prints; without it the answer is never clean.
    /// Changes nothing.
    pub fn check(&self, highest: Option<u64>) -> Result<Answer, Error> {
        self.send(What::Check { highest })
    }
    /// Repairs a held map, until it is clean or what is left is the operator's.
    ///
    /// If it stops with rows in [`Answer::newer`], it has changed nothing, or nothing
    /// more: export those shards, compare, and call it with [`Answer::accept`]. It goes
    /// on only if they are still exactly those rows.
    ///
    /// A call takes up to 20 s. If there is more to do, [`Answer::again`] is not empty:
    /// call it with that, and with the same `accept`, in another event. Both are empty
    /// in the first call.
    pub fn repair(&self, highest: u64, accept: &[u8], again: &[u8]) -> Result<Answer, Error> {
        self.send(What::Repair {
            highest,
            accept: accept.to_vec(),
            again: again.to_vec(),
        })
    }
    /// Clears a range that a repair set aside, as the advice writes it out: served
    /// again by its shard, or its rows deleted. Answers what a check says then.
    pub fn clear_aside(
        &self,
        highest: u64,
        shard: u64,
        lo: u64,
        how: AsideHow,
    ) -> Result<Answer, Error> {
        self.send(What::ClearAside {
            highest,
            shard,
            lo,
            how,
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;

    fn hex(s: &str) -> Vec<u8> {
        if s == "-" {
            Vec::new()
        } else {
            wire::unhex(s).unwrap()
        }
    }
    fn asked(op: &str, fields: &str) -> Ask {
        let f: Vec<_> = fields.split(',').collect();
        let what = match op {
            "about" => What::About,
            "check" => What::Check {
                highest: f[3].parse().ok(),
            },
            "repair" => What::Repair {
                highest: f[3].parse().unwrap(),
                accept: hex(f[4]),
                again: hex(f[5]),
            },
            _ => What::ClearAside {
                highest: f[3].parse().unwrap(),
                shard: f[4].parse().unwrap(),
                lo: f[5].parse().unwrap(),
                how: match f[6].split(' ').collect::<Vec<_>>()[..] {
                    ["drop", rows, of] => AsideHow::Drop {
                        rows: rows.parse().unwrap(),
                        of: of.into(),
                    },
                    _ => AsideHow::Reopen,
                },
            },
        };
        Ask {
            class: f[0].into(),
            map: f[1].into(),
            directory: f[2].into(),
            what,
        }
    }
    #[test]
    fn operator_vectors() {
        let mut seen = 0;
        let all = include_str!("operator-vectors.txt").lines();
        for line in all.filter(|l| !l.is_empty() && !l.starts_with('#')) {
            let p: Vec<_> = line.split('|').collect();
            if p[0] == "missing" {
                assert_eq!(no_operator(&Names::new("kv", "users")), p[2], "{line}");
                seen += 1;
                continue;
            }
            let body = hex(p.last().unwrap());
            if p[0] == "answer" {
                let texts = |s: &str| {
                    let all = s.split(';').filter(|_| s != "-");
                    all.map(str::to_owned).collect::<Vec<_>>()
                };
                let finding = |t: String| Finding {
                    blocks: t.starts_with('!'),
                    text: t.trim_start_matches('!').into(),
                };
                let want = Answer {
                    clean: p[1] == "clean",
                    lines: texts(p[2]).into_iter().map(finding).collect(),
                    advice: texts(p[3]),
                    newer: texts(p[4]),
                    accept: hex(p[5]),
                    again: hex(p[6]),
                    waits: texts(p[7]).concat(),
                };
                assert!(body.starts_with(&want.encode()), "{line}");
                assert_eq!(Answer::decode(&body), Some(want), "{line}");
                assert_eq!(Answer::decode(&body[..body.len() / 2]), None, "{line}");
            } else {
                let ask = asked(p[0], p[1]);
                assert_eq!((ask.op(), ask.encode()), (p[0], body.clone()), "{line}");
                assert_eq!(Ask::decode(p[0], &body), Some(ask), "{line}");
            }
            seen += 1;
        }
        assert_eq!(seen, 14);
    }
    #[test]
    fn who_may_call() {
        let may = |caller, allowed| may_call(caller, allowed);
        assert!(may("acme/app/main", None) && may("acme/_front/main", None));
        assert!(!may("", None), "from outside");
        assert!(may("acme/admin/a%2Fb", Some("web, admin")));
        assert!(!may("acme/app/admin", Some("web, admin")));
        assert!(!may("acme/app/main", Some("")), "nobody");
        // What a command is told, and where to add it.
        let told = refused("acme/_command/main");
        assert!(
            told.contains("Add `_command` there") && told.contains(CALLERS_VAR),
            "{told}"
        );
    }
    #[test]
    fn a_list_comes_back_as_it_was_given() {
        let key = |key: &[u8], how, there| newer::Key {
            key: key.to_vec(),
            how,
            here: 41,
            there,
        };
        let one = Newer {
            shard: 1,
            of: Some("a.0".into()),
            lo: 8,
            hi: None,
            gone: 1,
            older: 150,
            other: 0,
            latest: 41,
            keys: vec![],
            named: 0,
            named_of: None,
            digest: Some((5, u64::MAX)),
            map: 3,
            keeper_of: Some("k.0".into()),
            directory_of: None,
            at: 9,
            serves: false,
        };
        // A shard of 0.19 gives no digest.
        let keys = vec![
            key(b"user:42", How::Older, Some(7)),
            key(&[0xff], How::Gone, None),
        ];
        let old = Newer {
            digest: None,
            keys,
            ..one.clone()
        };
        // It serves the range, and is of an SDK that cannot compare.
        let serves = Newer {
            of: None,
            digest: None,
            serves: true,
            ..one.clone()
        };
        let all = vec![one, old, serves];
        let value = newer::to_value(&all);
        let mut back = all.clone();
        back[1].keys.clear();
        assert_eq!(newer::from_value(&value), Some(back));
        assert_eq!(newer::from_value(b""), Some(vec![]));
        for bad in [&value[..value.len() - 1], b"\0\0\0\x01x", b"nothing"] {
            assert_eq!(newer::from_value(bad), None);
        }
        let text = told(&all[1]);
        assert!(text.contains("\n  user:42: version 41 on shard 1, version 7 on shard 0"));
        assert!(text.contains("not there on shard 0") && text.ends_with("and 149 more"));
    }
}
