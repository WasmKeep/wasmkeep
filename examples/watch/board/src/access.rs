//! Who may see the board: the owner, by a key in a header or a cookie that
//! the key gave, and the probes, each by its own key.

use std::cell::RefCell;

use wasmkeep_sdk::actors;
use wasmkeep_sdk::env;
use wasmkeep_sdk::http::{self, IncomingRequest, ResponseOutparam};
use watch_checks::{MIN_KEY, sign, signed};

use crate::{DAY_MS, HTML, TEXT, answer, now};

const COOKIE: &str = "watch_session";
/// How long a log-in lasts.
const SESSION_DAYS: i64 = 30;
/// Wrong keys taken in [`WINDOW_MS`], from everyone together: behind a proxy
/// they all come from one address. A cookie that is good keeps working.
const ATTEMPTS: usize = 20;
const WINDOW_MS: i64 = 600_000;

pub(crate) struct Keys {
    owner: String,
    /// Name and key.
    pub probes: Vec<(String, String)>,
}

/// The keys, or `None` if any is missing, short or not understood: then
/// nobody gets in.
pub(crate) fn keys() -> Option<Keys> {
    let owner = env::get("WATCH_KEY")?.trim().to_owned();
    let mut probes: Vec<(String, String)> = Vec::new();
    for entry in env::get("PROBE_KEYS")?.split(',') {
        let (name, key) = entry.trim().split_once(':')?;
        let good_name = !name.is_empty()
            && name.len() <= 32
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
        if !good_name || key.len() < MIN_KEY || key == owner {
            return None;
        }
        if probes.iter().any(|(n, k)| n == name || k == key) {
            return None;
        }
        probes.push((name.to_owned(), key.to_owned()));
    }
    (owner.len() >= MIN_KEY && probes.len() <= 16).then_some(Keys { owner, probes })
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Who {
    /// Sent the key itself.
    Owner,
    /// Has a cookie: reads only.
    Reader,
    Nobody,
    /// Sent a key after too many wrong ones: not looked at.
    TooMany,
}

thread_local! {
    /// When the last wrong keys came. In memory: an attempt must not cost a
    /// write, and this actor stays awake while probes report.
    static WRONG: RefCell<Vec<i64>> = const { RefCell::new(Vec::new()) };
}

/// Whether `given` is the owner's key; `None` past the limit of attempts.
fn try_key(keys: &Keys, given: &str) -> Option<bool> {
    WRONG.with_borrow_mut(|wrong| {
        let now = now();
        wrong.retain(|at| now - at < WINDOW_MS);
        if wrong.len() >= ATTEMPTS {
            return None;
        }
        let good = same(given.as_bytes(), keys.owner.as_bytes());
        if !good {
            wrong.push(now);
        }
        Some(good)
    })
}

/// Compares without stopping at the first difference, so the time taken
/// does not tell how much of a guess was right.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn header(request: &IncomingRequest, name: &str) -> Option<String> {
    let value = request.headers().get(name).into_iter().next()?;
    String::from_utf8(value).ok()
}

pub(crate) fn who(request: &IncomingRequest, keys: &Keys) -> Who {
    if let Some(sent) = header(request, "authorization") {
        return match sent.strip_prefix("Bearer ").map(|k| try_key(keys, k)) {
            Some(Some(true)) => Who::Owner,
            Some(None) => Who::TooMany,
            _ => Who::Nobody,
        };
    }
    let cookies = request.headers().get("cookie");
    let session = cookies.iter().find_map(|line| {
        String::from_utf8_lossy(line).split(';').find_map(|c| {
            let (name, value) = c.trim().split_once('=')?;
            (name == COOKIE).then(|| value.to_owned())
        })
    });
    let good = session.is_some_and(|s| {
        let Some((until, signature)) = s.split_once('.') else {
            return false;
        };
        let Ok(until) = until.parse::<u64>() else {
            return false;
        };
        i64::try_from(until).is_ok_and(|t| t > now())
            && signed(&keys.owner, "session", "", until, b"", signature)
    });
    if good { Who::Reader } else { Who::Nobody }
}

/// Where this actor is, as a browser sees it, for the cookie's path.
fn self_path() -> String {
    let me = actors::self_address();
    format!("/actor/{}/{}", me.class, me.name)
}

fn cookie(value: &str, seconds: i64) -> String {
    // Secure: a browser keeps it on https, and on http only for this machine
    // itself (http://localhost, an ssh tunnel).
    format!(
        "{COOKIE}={value}; Path={}; Max-Age={seconds}; HttpOnly; Secure; SameSite=Strict",
        self_path()
    )
}

pub(crate) fn login(request: &IncomingRequest, out: ResponseOutparam, keys: &Keys) {
    let body = http::read_body(request, 1024).unwrap_or_default();
    let body = String::from_utf8(body).unwrap_or_default();
    // A key is letters, digits and signs that a form may write as %XX.
    let given = body
        .split('&')
        .find_map(|f| f.strip_prefix("key="))
        .map(unescape)
        .unwrap_or_default();
    match try_key(keys, given.trim()) {
        None => answer(
            out,
            429,
            TEXT,
            &[("retry-after", "600")],
            "too many attempts, wait ten minutes\n",
        ),
        Some(false) => form(out, "That is not the key."),
        Some(true) => {
            let until = u64::try_from(now() + SESSION_DAYS * DAY_MS).unwrap_or(0);
            let value = format!("{until}.{}", sign(&keys.owner, "session", "", until, b""));
            answer(
                out,
                303,
                TEXT,
                &[
                    ("set-cookie", &cookie(&value, SESSION_DAYS * 86_400)),
                    ("location", &format!("{}/", self_path())),
                ],
                "",
            );
        }
    }
}

pub(crate) fn logout(out: ResponseOutparam) {
    answer(
        out,
        303,
        TEXT,
        &[
            ("set-cookie", &cookie("", 0)),
            ("location", &format!("{}/", self_path())),
        ],
        "",
    );
}

fn unescape(s: &str) -> String {
    let mut bytes = Vec::with_capacity(s.len());
    let mut rest = s.as_bytes();
    while let [first, tail @ ..] = rest {
        rest = tail;
        match first {
            b'+' => bytes.push(b' '),
            b'%' => {
                let hex = tail.get(..2).and_then(|h| std::str::from_utf8(h).ok());
                match hex.and_then(|h| u8::from_str_radix(h, 16).ok()) {
                    Some(b) => {
                        bytes.push(b);
                        rest = &tail[2..];
                    }
                    None => bytes.push(b'%'),
                }
            }
            b => bytes.push(*b),
        }
    }
    String::from_utf8(bytes).unwrap_or_default()
}

/// The log-in page: 401, and nothing about what is behind it.
pub(crate) fn form(out: ResponseOutparam, said: &str) {
    // A link from another site (an identity provider's page, a chat) comes
    // without the SameSite=Strict cookie. The script asks again from here,
    // where the cookie goes with it. The nonce lets this script alone run.
    let nonce = format!(
        "{:016x}",
        wasmkeep_sdk::wasi::random::random::get_random_u64()
    );
    let policy = format!(
        "default-src 'none'; script-src 'nonce-{nonce}'; style-src 'unsafe-inline'; \
         connect-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'"
    );
    let page = include_str!("login.html")
        .replace("{SAID}", said)
        .replace("{SELF}", &self_path())
        .replace("{NONCE}", &nonce);
    answer(
        out,
        401,
        HTML,
        &[("content-security-policy", &policy)],
        page,
    );
}
