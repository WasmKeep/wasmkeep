//! An actor that stores and lists files with the Rust SDK
//! (`wasmkeep_sdk::blobs`, ADR 0030), behind the same routes as the
//! TypeScript one in `../files-ts` (crates/wasmkeep-server/tests/cluster/blobs.rs
//! runs both):
//! - `PUT /files/KEY[?type=T]` with the body (`If-None-Match: *` and
//!   `If-Match: E` as conditions): answers `ok ETAG SIZE TYPE`
//! - `GET /files/KEY`: the body; `GET /info/KEY`: `SIZE TYPE`
//! - `DELETE /files/KEY`: `ok`
//! - `GET /all?prefix=P&page=N`: every key under P, one a line, through
//!   the paged iterator, N a page
//! - `GET /page?prefix=P&limit=N[&after=A]`: one page, then `next=KEY|-`
//! - `GET /link/KEY[?inline]`, `GET /upload-link/KEY`: a download or upload link
//! - Rust only: `POST /stream/KEY?n=N` writes N bytes (`i % 251`) through
//!   `open_write` (with `&leave=1`, returns `left` with the write still
//!   open); `GET /stream/KEY[?start=S&len=L]` reads through
//!   `open_read`: `read=N sum=SUM`
//! - `POST /parts/KEY?n=N&part=P` writes the same bytes in parts of P and
//!   finishes: `ok N` (with `&then=abandon`, gives up instead: `abandoned`; with
//!   `&then=leave`, keeps the writer for a later event: `left`)
//! - `GET /parts/KEY?part=P[&start=S&len=L]` reads in parts of P: `SIZE READ good`
//!   when each part began and ended as written (with `&then=leave`, reads one
//!   part and keeps the reader: `left`)
//! - `GET /left/read` and `GET /left/write`: what the kept one still does
//! - `GET /many/KEY`: 17 reads at once, then one after they are closed: the
//!   17th's error, and `1`
//! - Rust only: `POST /init-open?n=N&then=clear|later&alarm=MS` sets an
//!   alarm MS from now and arms the next `on-init` (the next version's) to
//!   write N bytes to `init-open` through `open_write`, leave the write
//!   open, `put` `init-done`, then clear the alarm (`clear`) or move it an
//!   hour out; `GET /alarm`: `none` or `set`
//!
//! A missing file answers 404 `none`; an error `err:KIND[: TEXT]` with 400, 403,
//! 409, 413 or 503.

use std::io::{Read as _, Write as _};

use wasmkeep_sdk::blobs::{self, BlobError, DownloadOptions, PutOptions};
use wasmkeep_sdk::http::{self, IncomingRequest, ResponseOutparam};
use wasmkeep_sdk::{Actor, Value, alarms, now_ms, params, storage};

struct Files;

impl Actor for Files {
    fn on_init() -> Result<(), String> {
        storage::exec(
            "CREATE TABLE IF NOT EXISTS armed (n INTEGER NOT NULL, clear INTEGER NOT NULL)",
            &[],
        )
        .map_err(|e| e.to_string())?;
        let armed = storage::query("SELECT n, clear FROM armed", &[]).map_err(|e| e.to_string())?;
        let (Some(n), Some(clear)) = (
            armed.get(0, "n").and_then(Value::as_i64),
            armed.get(0, "clear").and_then(Value::as_i64),
        ) else {
            return Ok(());
        };
        storage::exec("DELETE FROM armed", &[]).map_err(|e| e.to_string())?;
        // A write left open by init: neither finished nor dropped.
        let mut w =
            blobs::open_write("init-open", &PutOptions::new()).map_err(|e| format!("{e:?}"))?;
        w.write_all(&vec![7u8; usize::try_from(n).unwrap_or(0)])
            .map_err(|e| e.to_string())?;
        std::mem::forget(w);
        // What the test waits for, without an event of its own.
        blobs::put("init-done", b"done", &PutOptions::new()).map_err(|e| format!("{e:?}"))?;
        if clear == 1 {
            alarms::clear_alarm();
        } else {
            alarms::set_alarm(now_ms() + 3_600_000);
        }
        Ok(())
    }
}

fn query(q: &str, key: &str) -> Option<String> {
    q.split('&').find_map(|p| match p.split_once('=') {
        Some((k, v)) if k == key => Some(v.to_owned()),
        _ => None,
    })
}

fn error(e: &BlobError) -> (u16, String) {
    let (status, text) = match e {
        BlobError::InvalidKey(m) => (400, format!("invalid-key: {m}")),
        BlobError::NotAllowed(m) => (403, format!("not-allowed: {m}")),
        BlobError::Conflict => (409, "conflict".to_owned()),
        BlobError::TooLarge => (413, "too-large".to_owned()),
        BlobError::QuotaExceeded => (507, "quota-exceeded".to_owned()),
        BlobError::Unavailable(m) => (503, format!("unavailable: {m}")),
    };
    (status, format!("err:{text}"))
}

fn route(
    method: &str,
    full: &str,
    if_match: Option<String>,
    if_none: bool,
    body: &[u8],
) -> (u16, Vec<u8>) {
    let (path, q) = full.split_once('?').unwrap_or((full, ""));
    if path == "/init-open" && method == "POST" {
        let num = |k: &str| query(q, k).and_then(|v| v.parse::<i64>().ok()).unwrap_or(0);
        let clear = i64::from(query(q, "then").as_deref() == Some("clear"));
        let armed = storage::exec(
            "CREATE TABLE IF NOT EXISTS armed (n INTEGER NOT NULL, clear INTEGER NOT NULL)",
            &[],
        )
        .and_then(|_| {
            storage::exec(
                "INSERT INTO armed VALUES (?1, ?2)",
                &params![num("n"), clear],
            )
        });
        if let Err(e) = armed {
            return (500, format!("err:sql:{e}").into_bytes());
        }
        alarms::set_alarm(now_ms() + u64::try_from(num("alarm")).unwrap_or(0));
        return (200, b"armed".to_vec());
    }
    if path == "/alarm" {
        let set = alarms::get_alarm().is_some();
        return (
            200,
            if set {
                b"set".to_vec()
            } else {
                b"none".to_vec()
            },
        );
    }
    let text = |r: Result<String, BlobError>| match r {
        Ok(t) => (200, t.into_bytes()),
        Err(e) => {
            let (s, t) = error(&e);
            (s, t.into_bytes())
        }
    };
    if let Some(key) = path.strip_prefix("/files/") {
        return match method {
            "PUT" => {
                let mut options = PutOptions::new();
                if let Some(t) = query(q, "type") {
                    options = options.content_type(t);
                }
                if let Some(e) = if_match {
                    options = options.if_match(e);
                } else if if_none {
                    options = options.if_absent();
                }
                text(
                    blobs::put(key, body, &options)
                        .map(|i| format!("ok {} {} {}", i.etag, i.size, i.content_type)),
                )
            }
            "DELETE" => text(blobs::delete(key).map(|()| "ok".into())),
            _ => match blobs::get(key) {
                Ok(Some((_, bytes))) => (200, bytes),
                Ok(None) => (404, b"none".to_vec()),
                Err(e) => text(Err(e)),
            },
        };
    }
    if let Some(key) = path.strip_prefix("/info/") {
        return match blobs::head(key) {
            Ok(Some(i)) => (200, format!("{} {}", i.size, i.content_type).into_bytes()),
            Ok(None) => (404, b"none".to_vec()),
            Err(e) => text(Err(e)),
        };
    }
    if path == "/all" {
        let prefix = query(q, "prefix").unwrap_or_default();
        let page = query(q, "page")
            .and_then(|p| p.parse().ok())
            .unwrap_or(1_000);
        return text(
            blobs::list_all_by(&prefix, page)
                .map(|i| i.map(|i| i.key))
                .collect::<Result<Vec<_>, _>>()
                .map(|keys| keys.join("\n")),
        );
    }
    if path == "/page" {
        let prefix = query(q, "prefix").unwrap_or_default();
        let limit = query(q, "limit")
            .and_then(|p| p.parse().ok())
            .unwrap_or(1_000);
        let after = query(q, "after");
        return text(blobs::list(&prefix, after.as_deref(), limit).map(|l| {
            let mut out: Vec<String> = l.entries.into_iter().map(|e| e.key).collect();
            out.push(format!("next={}", l.next.as_deref().unwrap_or("-")));
            out.join("\n")
        }));
    }
    if let Some(key) = path.strip_prefix("/link/") {
        let options = DownloadOptions {
            inline: q == "inline",
            ..DownloadOptions::default()
        };
        return text(blobs::link_download(key, &options));
    }
    if let Some(key) = path.strip_prefix("/upload-link/") {
        return text(blobs::link_upload(key, 10, "image/png", None).map(|l| l.url));
    }
    if let Some(r) = parts(method, path, q, if_none) {
        return r.map_or_else(|e| text(Err(e)), |(s, t)| (s, t.into_bytes()));
    }
    if let Some(key) = path.strip_prefix("/stream/") {
        if method == "POST" {
            let n: usize = query(q, "n").and_then(|v| v.parse().ok()).unwrap_or(0);
            // `i % 251`, made by copying one period: cheap enough for the
            // event's CPU budget on a slow machine (computing each byte of
            // 16 MiB is not).
            let period: Vec<u8> = (0..251u8).collect();
            let mut bytes = Vec::with_capacity(n);
            while bytes.len() < n {
                let take = (n - bytes.len()).min(period.len());
                bytes.extend_from_slice(&period[..take]);
            }
            let mut w = match blobs::open_write(key, &PutOptions::new()) {
                Ok(w) => w,
                Err(e) => return text(Err(e)),
            };
            if let Err(e) = w.write_all(&bytes) {
                return (500, format!("err:write:{e}").into_bytes());
            }
            if query(q, "leave").is_some() {
                // Returns with the write still open: neither finished nor
                // dropped.
                std::mem::forget(w);
                return (200, b"left".to_vec());
            }
            return text(w.finish().map(|i| format!("ok {}", i.size)));
        }
        let range = match (query(q, "start"), query(q, "len")) {
            (Some(s), Some(l)) => s.parse().ok().zip(l.parse().ok()),
            _ => None,
        };
        return match blobs::open_read(key, range) {
            Ok(Some((_, mut r))) => {
                // Read and added up a buffer at a time, never all of it
                // held: within the event's CPU budget on a slow machine.
                let mut buf = vec![0u8; 65_536];
                let (mut read, mut sum) = (0usize, 0u64);
                loop {
                    match r.read(&mut buf) {
                        Ok(0) => break,
                        Ok(k) => {
                            read += k;
                            sum += byte_sum(&buf[..k]);
                        }
                        Err(e) => return (500, format!("err:read:{e}").into_bytes()),
                    }
                }
                (200, format!("read={read} sum={sum}").into_bytes())
            }
            Ok(None) => (404, b"none".to_vec()),
            Err(e) => text(Err(e)),
        };
    }
    (404, b"no route".to_vec())
}

thread_local! {
    /// What an event left open, for a later one.
    static READER: std::cell::RefCell<Option<blobs::Reader>> = const { std::cell::RefCell::new(None) };
    static WRITER: std::cell::RefCell<Option<blobs::Writer>> = const { std::cell::RefCell::new(None) };
}

fn broken(e: &std::io::Error) -> BlobError {
    BlobError::Unavailable(e.to_string())
}

/// Reads `r` to its end in parts of `part`: how much, and whether each part of
/// it is the pattern's from `at`.
fn read_parts(
    r: &mut blobs::Reader,
    part: usize,
    mut at: usize,
) -> Result<(usize, bool), BlobError> {
    let mut buf = vec![0; part];
    let (mut read, mut good) = (0, true);
    loop {
        let n = r.read(&mut buf).map_err(|e| broken(&e))?;
        if n == 0 {
            return Ok((read, good));
        }
        good &= usize::from(buf[0]) == at % 251 && usize::from(buf[n - 1]) == (at + n - 1) % 251;
        read += n;
        at += n;
    }
}

/// The routes every SDK has of the streams; `None` for another.
fn parts(
    method: &str,
    path: &str,
    q: &str,
    if_none: bool,
) -> Option<Result<(u16, String), BlobError>> {
    let num = |k: &str| query(q, k).and_then(|v| v.parse::<usize>().ok());
    let then = query(q, "then").unwrap_or_default();
    let part = num("part").unwrap_or(65_536);
    let missing = || Ok((404, "none".to_owned()));
    let ok = |s: String| Ok((200, s));
    if path == "/left/read" {
        let mut r = READER.take()?;
        return Some(read_parts(&mut r, part, part).and_then(|(n, _)| ok(format!("read {n}"))));
    }
    if path == "/left/write" {
        let mut w = WRITER.take()?;
        let _ = w.write_all(b"more");
        return Some(w.finish().and_then(|i| ok(format!("ok {}", i.size))));
    }
    if let Some(key) = path.strip_prefix("/many/") {
        let mut open = Vec::new();
        let refused = loop {
            match blobs::open_read(key, None) {
                Ok(Some((_, r))) => open.push(r),
                Ok(None) => return Some(missing()),
                Err(e) => break error(&e).1,
            }
        };
        let many = open.len();
        open.clear();
        let again = blobs::open_read(key, None).map(|r| usize::from(r.is_some()));
        return Some(again.and_then(|n| ok(format!("{many} {refused} {n}"))));
    }
    let key = path.strip_prefix("/parts/")?;
    if method == "POST" {
        let mut options = PutOptions::new();
        if if_none {
            options = options.if_absent();
        }
        let mut w = match blobs::open_write(key, &options) {
            Ok(w) => w,
            Err(e) => return Some(Err(e)),
        };
        let pattern: Vec<u8> = (0..=250).cycle().take(part + 251).collect();
        let (n, mut at) = (num("n").unwrap_or(0), 0);
        while at < n {
            let from = at % 251;
            let now = part.min(n - at);
            // Why it failed, `finish` says.
            if w.write_all(&pattern[from..from + now]).is_err() {
                break;
            }
            at += now;
        }
        return Some(match then.as_str() {
            "abandon" => ok("abandoned".into()),
            "leave" => {
                WRITER.set(Some(w));
                ok("left".into())
            }
            _ => w.finish().and_then(|i| ok(format!("ok {}", i.size))),
        });
    }
    let start = num("start").unwrap_or(0);
    let range = (start > 0 || num("len").is_some()).then(|| {
        (
            start as u64,
            num("len").map_or(u64::MAX - start as u64, |l| l as u64),
        )
    });
    Some(match blobs::open_read(key, range) {
        Err(e) => Err(e),
        Ok(None) => missing(),
        Ok(Some((_, mut r))) if then == "leave" => {
            let one = r.read(&mut vec![0; part]).map_err(|e| broken(&e));
            READER.set(Some(r));
            one.and_then(|_| ok("left".into()))
        }
        Ok(Some((i, mut r))) => read_parts(&mut r, part, start).and_then(|(n, good)| {
            ok(format!(
                "{} {n} {}",
                i.size,
                if good { "good" } else { "bad" }
            ))
        }),
    })
}

/// The bytes of `b` added up, eight at a time: cheap enough for the
/// event's CPU budget over 16 MiB on a slow machine.
fn byte_sum(b: &[u8]) -> u64 {
    const BYTES: u64 = 0x00ff_00ff_00ff_00ff;
    const PAIRS: u64 = 0x0000_ffff_0000_ffff;
    let mut words = b.chunks_exact(8);
    let mut sum = 0u64;
    for w in &mut words {
        let w = u64::from_le_bytes([w[0], w[1], w[2], w[3], w[4], w[5], w[6], w[7]]);
        let pairs = (w & BYTES) + ((w >> 8) & BYTES);
        let quads = (pairs & PAIRS) + ((pairs >> 16) & PAIRS);
        sum += (quads & 0xffff_ffff) + (quads >> 32);
    }
    sum + words.remainder().iter().map(|&x| u64::from(x)).sum::<u64>()
}

impl http::Guest for Files {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let full = request.path_with_query().unwrap_or_default();
        let method = http::method_name(&request.method());
        let headers = http::request_headers(&request);
        let if_match = headers.get("if-match").map(str::to_owned);
        let if_none = headers.get("if-none-match") == Some("*");
        let body = http::read_body(&request, 16 << 20).unwrap_or_default();
        let (status, answer) = route(&method, &full, if_match, if_none, &body);
        http::respond(out, status, "text/plain", &answer);
    }
}

wasmkeep_sdk::export!(Files);
