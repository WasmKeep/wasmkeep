//! Serving node links (ADR 0030, sections 4 and 8): `GET`, `HEAD` and `PUT` of
//! `/_wasmkeep/blobs/v1/<token>` on the public port, checked by the app
//! runtime its hostname picked, under that runtime's key. Nothing of the
//! token is used before its MAC is checked, and a token is refused before
//! any body is read.

use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt as _;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Frame;
use hyper::{Request, Response, StatusCode};
use tokio::time::Instant;
use wasmkeep_wit::wasmkeep::actor::blobs::{BlobError, BlobInfo, Condition};
use wasmtime_wasi_http::p2::bindings::http::types::ErrorCode;
use wasmtime_wasi_http::p2::body::HyperOutgoingBody;

use super::downloads::Download;
use super::links::{NODE_LINK_PATH, disposition};
use super::streams::Source;
use super::token::{Grant, Token};
use super::{Blobs, Namespace, Write, keys, now_ms};
use crate::http::text_response;

/// How long past its expiry an upload that started in time may run.
const UPLOAD_GRACE_MS: u64 = 60 * 60 * 1_000;
/// How long an upload's body may send nothing before it is aborted.
const UPLOAD_IDLE: Duration = Duration::from_secs(60);
/// The slowest average an upload's body may arrive at, in bytes a second,
/// once [`UPLOAD_RATE_GRACE`] has passed: 16 KiB/s (128 kbit/s), below a
/// poor mobile link, so its whole size is not held for a client that
/// trickles.
const UPLOAD_MIN_RATE: u64 = 16 * 1024;
/// How long an upload's body may take before its average rate counts:
/// for a connection's slow start and a phone between cells.
const UPLOAD_RATE_GRACE: Duration = Duration::from_secs(30);

fn refuse(status: StatusCode, text: &str) -> Response<HyperOutgoingBody> {
    let mut r = text_response(status, text);
    secure(&mut r);
    r
}

/// The headers of section 8 on every answer from the app's origin: never
/// sniffed, sandboxed, not readable from another origin, never shared.
fn secure(r: &mut Response<HyperOutgoingBody>) {
    let h = r.headers_mut();
    for (name, value) in [
        ("x-content-type-options", "nosniff"),
        ("content-security-policy", "sandbox; default-src 'none'"),
        ("cross-origin-resource-policy", "same-origin"),
        ("referrer-policy", "no-referrer"),
    ] {
        h.insert(name, hyper::header::HeaderValue::from_static(value));
    }
    h.entry(hyper::header::CACHE_CONTROL)
        .or_insert(hyper::header::HeaderValue::from_static("private, no-store"));
}

/// The app is over its stored-bytes limit (`--max-app-blob-bytes`).
fn over_quota() -> Response<HyperOutgoingBody> {
    refuse(
        StatusCode::INSUFFICIENT_STORAGE,
        "the app is over its storage limit\n",
    )
}

/// Answers a node link. `deleted`: the app's tombstone was seen, and every
/// token is refused.
pub(crate) async fn serve<B>(
    blobs: &Blobs,
    deleted: bool,
    req: Request<B>,
) -> Response<HyperOutgoingBody>
where
    B: hyper::body::Body<Data = Bytes> + Unpin,
{
    let Some(links) = blobs.links() else {
        return refuse(StatusCode::NOT_FOUND, "not found\n");
    };
    if deleted {
        return refuse(StatusCode::FORBIDDEN, "this link is not valid\n");
    }
    let Some(spelled) = req.uri().path().strip_prefix(NODE_LINK_PATH) else {
        return refuse(StatusCode::NOT_FOUND, "not found\n");
    };
    if req.uri().query().is_some() {
        return refuse(StatusCode::FORBIDDEN, "this link is not valid\n");
    }
    let bad = || bad(blobs);
    // Which keys a token is checked under is its form's to say, and what is done with one
    // that opens is the app's: a link of the form that whoever reads the bucket can make
    // is never taken for a file of an app that encrypts its files. No bucket is asked
    // before a MAC holds.
    let open_form = !super::token::is_sealed_form(spelled);
    let token = if !open_form {
        let Ok(keys) = links.sealed() else {
            return bad();
        };
        let Ok(token) = Token::open_under(spelled, keys) else {
            return bad();
        };
        token
    } else {
        let Ok(key) = links.key() else {
            return not_yet();
        };
        let Ok(token) = Token::open(spelled, key) else {
            return bad();
        };
        if let Some(no) = refused_now(blobs, open_form).await {
            return no;
        }
        token
    };
    // Under this app's key, so its own; the fields are checked anyway.
    if token.tenant != links.tenant || token.app != links.app || token.epoch != links.epoch {
        crate::metrics::blob_node_link(blobs.labels(), "wrong_app");
        return refuse(StatusCode::FORBIDDEN, "this link is not valid\n");
    }
    let Some(ns) = Namespace::from_token(&token.namespace) else {
        return bad();
    };
    if keys::check_key(&token.key).is_err() {
        return bad();
    }
    let now = now_ms();
    if now >= token.expires_at_ms {
        crate::metrics::blob_node_link(blobs.labels(), "expired");
        return refuse(StatusCode::FORBIDDEN, "this link has expired\n");
    }
    match &token.grant {
        Grant::Download { inline, filename } => {
            if !matches!(*req.method(), hyper::Method::GET | hyper::Method::HEAD) {
                return refuse(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "a download link takes GET and HEAD only\n",
                );
            }
            let link = Link {
                inline: *inline,
                filename: filename.as_deref(),
                left: token.expires_at_ms.saturating_sub(now) / 1_000,
            };
            // This node may have heard only from the file that files are encrypted. Then such a
            // link gives none of it.
            let still = async |answer: Response<HyperOutgoingBody>| {
                if let Some(no) = refused_now(blobs, open_form).await {
                    return no;
                }
                // A range that is not in the file is an answer too.
                let good = [
                    StatusCode::OK,
                    StatusCode::PARTIAL_CONTENT,
                    StatusCode::RANGE_NOT_SATISFIABLE,
                ];
                if good.contains(&answer.status()) {
                    crate::metrics::blob_node_link(blobs.labels(), "ok");
                }
                answer
            };
            if req.method() == hyper::Method::HEAD {
                let mut r = describe(blobs, &ns, &token.key, &link).await;
                *r.body_mut() = nothing();
                return still(r).await;
            }
            let Some(open) = super::downloads::process().begin() else {
                crate::metrics::blob_node_link(blobs.labels(), "full");
                let mut r = refuse(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "this node has as many downloads open as it takes; retry\n",
                );
                let wait = hyper::header::HeaderValue::from_static("1");
                r.headers_mut().insert(hyper::header::RETRY_AFTER, wait);
                return r;
            };
            still(download(blobs, &ns, &token.key, &link, req.headers(), open).await).await
        }
        Grant::Upload { size, content_type } => {
            if req.method() != hyper::Method::PUT {
                return refuse(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "an upload link takes PUT only\n",
                );
            }
            upload(blobs, &ns, &token, *size, content_type, open_form, req).await
        }
    }
}

fn bad(blobs: &Blobs) -> Response<HyperOutgoingBody> {
    crate::metrics::blob_node_link(blobs.labels(), "bad_token");
    refuse(StatusCode::FORBIDDEN, "this link is not valid\n")
}

fn not_yet() -> Response<HyperOutgoingBody> {
    refuse(
        StatusCode::SERVICE_UNAVAILABLE,
        "links are not served yet; retry\n",
    )
}

/// The refusal of a link of the form that whoever reads the bucket can make (`open_form`), by how
/// the app's files stand now; `None`: it is good.
async fn refused_now(blobs: &Blobs, open_form: bool) -> Option<Response<HyperOutgoingBody>> {
    if !open_form {
        return None;
    }
    match blobs.node_links().await {
        Ok(links) if links.takes_open() => None,
        Ok(_) => Some(bad(blobs)),
        Err(_) => Some(not_yet()),
    }
}

/// What a download link says of its answer.
struct Link<'a> {
    inline: bool,
    filename: Option<&'a str>,
    /// Seconds it is still good for.
    left: u64,
}

/// How often a file that is written again while it is opened is looked at again.
const LOOKS: u32 = 3;

fn no_file() -> Response<HyperOutgoingBody> {
    refuse(StatusCode::NOT_FOUND, "no such file\n")
}

fn unread() -> Response<HyperOutgoingBody> {
    refuse(
        StatusCode::SERVICE_UNAVAILABLE,
        "the file cannot be read now; retry\n",
    )
}

fn nothing() -> HyperOutgoingBody {
    BodyExt::map_err(http_body_util::Empty::new(), |never| match never {}).boxed_unsync()
}

/// The answer to a download of the whole file `info`, without its body.
fn head_of(link: &Link<'_>, key: &str, info: &BlobInfo) -> Response<HyperOutgoingBody> {
    // An attachment is always bytes, which `nosniff` keeps from running as
    // script or style; inline only a type no browser runs, checked again
    // on the file as it is now.
    let content_type = if link.inline {
        if !super::links::inline_safe(&info.content_type) {
            return refuse(StatusCode::FORBIDDEN, "this file is not shown inline\n");
        }
        info.content_type.clone()
    } else {
        keys::DEFAULT_CONTENT_TYPE.to_owned()
    };
    let name = super::links::filename(link.filename, key);
    let mut r = Response::new(nothing());
    for (name, value) in [
        (hyper::header::CONTENT_TYPE, content_type),
        (hyper::header::CONTENT_LENGTH, info.size.to_string()),
        (
            hyper::header::CONTENT_DISPOSITION,
            disposition(link.inline, &name),
        ),
        (
            hyper::header::CACHE_CONTROL,
            format!("private, max-age={}", link.left),
        ),
        (hyper::header::ACCEPT_RANGES, "bytes".to_owned()),
        (hyper::header::ETAG, etag(info)),
    ] {
        set(&mut r, name, &value);
    }
    secure(&mut r);
    r
}

/// Not one that a header cannot hold, nor an empty one.
fn set(r: &mut Response<HyperOutgoingBody>, name: hyper::header::HeaderName, value: &str) {
    if let Ok(v) = hyper::header::HeaderValue::from_str(value)
        && !value.is_empty()
    {
        r.headers_mut().insert(name, v);
    }
}

/// The file's ETag as a header has it: a bucket's is quoted already, one on disk is not.
fn etag(info: &BlobInfo) -> String {
    match info.etag.as_str() {
        "" => String::new(),
        quoted if quoted.ends_with('"') => quoted.to_owned(),
        bare => format!("\"{bare}\""),
    }
}

/// The answer to `HEAD`: that of a `GET` of the whole file. A range counts for `GET` alone
/// (RFC 9110, section 14.2).
async fn describe(
    blobs: &Blobs,
    ns: &Namespace,
    key: &str,
    link: &Link<'_>,
) -> Response<HyperOutgoingBody> {
    match blobs.head(ns, key).await {
        Ok(Some(info)) => head_of(link, key, &info),
        Ok(None) => no_file(),
        Err(_) => unread(),
    }
}

/// The one range that `range` asks of a file of `size` bytes, as start and length. `None`:
/// the whole file, for a header that is none, or that asks for several, as S3 does.
/// `Err`: nothing of it is in the file.
fn one_range(range: &str, size: u64) -> Option<Result<(u64, u64), ()>> {
    let (first, last) = range.trim().strip_prefix("bytes=")?.split_once('-')?;
    // Digits alone; one that no number holds is past every end.
    let number = |s: &str| {
        let digits = !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
        digits.then(|| s.parse::<u64>().unwrap_or(u64::MAX))
    };
    let (start, end) = match (number(first), number(last)) {
        (None, Some(suffix)) if first.is_empty() => {
            if suffix == 0 {
                return Some(Err(()));
            }
            // The last bytes of an empty file are the file.
            if size == 0 {
                return None;
            }
            (size.saturating_sub(suffix), u64::MAX)
        }
        (Some(start), None) if last.is_empty() => (start, u64::MAX),
        // Ends before it starts: no range at all.
        (Some(start), Some(end)) if end >= start => (start, end),
        _ => return None,
    };
    if start >= size {
        return Some(Err(()));
    }
    Some(Ok((start, end.min(size - 1) - start + 1)))
}

/// The `Range` that counts, if there is one: with an `If-Range`, only if that is the ETag
/// of the file as it is. A date never is: the file is sent whole then.
fn wanted<'a>(headers: &'a hyper::HeaderMap, info: &BlobInfo) -> Option<&'a str> {
    let text = |name| {
        let mut all = headers.get_all(name).iter();
        let one = all.next()?.to_str().ok()?;
        all.next().is_none().then_some(one)
    };
    let range = text(hyper::header::RANGE)?;
    if !headers.contains_key(hyper::header::IF_RANGE) {
        return Some(range);
    }
    let tag = etag(info);
    let same = !tag.is_empty() && text(hyper::header::IF_RANGE) == Some(tag.as_str());
    same.then_some(range)
}

async fn download(
    blobs: &Blobs,
    ns: &Namespace,
    key: &str,
    link: &Link<'_>,
    headers: &hyper::HeaderMap,
    open: Download,
) -> Response<HyperOutgoingBody> {
    let ranged = headers.contains_key(hyper::header::RANGE);
    for _ in 0..LOOKS {
        let mut part = None;
        // Without a range one request does. With one its answer depends on the file's size
        // and version, which are asked for first; then that part of that version.
        let (info, source) = if ranged {
            let found = match blobs.look(ns, key).await {
                Ok(Some(found)) => found,
                Ok(None) => return no_file(),
                Err(_) => return unread(),
            };
            let info = found.info.clone();
            let (start, length) = match wanted(headers, &info).and_then(|r| one_range(r, info.size))
            {
                Some(Err(())) => {
                    let mut r = refuse(
                        StatusCode::RANGE_NOT_SATISFIABLE,
                        "the range starts past the end of the file\n",
                    );
                    let size = format!("bytes */{}", info.size);
                    set(&mut r, hyper::header::CONTENT_RANGE, &size);
                    set(&mut r, hyper::header::ACCEPT_RANGES, "bytes");
                    return r;
                }
                Some(Ok(range)) => *part.insert(range),
                None => (0, info.size),
            };
            match blobs.open_part(ns, found, start, length).await {
                Ok(Some(source)) => (info, source),
                Ok(None) => return no_file(),
                // Written again in between, or not to be read: the next look says which.
                Err(_) => continue,
            }
        } else {
            match blobs.open_read(ns, key, None).await {
                Ok(Some(found)) => found,
                Ok(None) => return no_file(),
                Err(_) => return unread(),
            }
        };
        let mut r = head_of(link, key, &info);
        if r.status() != StatusCode::OK {
            return r;
        }
        if let Some((start, length)) = part {
            *r.status_mut() = StatusCode::PARTIAL_CONTENT;
            let range = format!("bytes {start}-{}/{}", start + length - 1, info.size);
            set(&mut r, hyper::header::CONTENT_RANGE, &range);
            set(&mut r, hyper::header::CONTENT_LENGTH, &length.to_string());
        }
        // The download is open for as long as its body is there.
        let stream = body_of(source).map(move |frame| {
            let _ = &open;
            frame
        });
        *r.body_mut() = BodyExt::map_err(StreamBody::new(stream), wasmtime_wasi_http::Error::from)
            .boxed_unsync();
        return r;
    }
    unread()
}

/// A file's bytes as response frames.
fn body_of(
    source: Source,
) -> futures_util::stream::BoxStream<'static, Result<Frame<Bytes>, ErrorCode>> {
    match source {
        Source::Empty => futures_util::stream::empty().boxed(),
        Source::Bucket(s) => s
            .map(|r| {
                r.map(Frame::data)
                    .map_err(|_| ErrorCode::InternalError(None))
            })
            .boxed(),
        Source::Disk { file, left } => {
            futures_util::stream::try_unfold((Some(file), left), |(file, left)| async move {
                let Some(mut file) = file.filter(|_| left > 0) else {
                    return Ok(None);
                };
                let want = left.min(64 * 1024) as usize;
                let (file, buf) = tokio::task::spawn_blocking(move || {
                    use std::io::Read as _;
                    let mut buf = vec![0u8; want];
                    let n = file.read(&mut buf)?;
                    buf.truncate(n);
                    Ok::<_, std::io::Error>((file, buf))
                })
                .await
                .map_err(|_| ErrorCode::InternalError(None))?
                .map_err(|_| ErrorCode::InternalError(None))?;
                if buf.is_empty() {
                    return Err(ErrorCode::InternalError(None));
                }
                let left = left - buf.len() as u64;
                Ok(Some((Frame::data(Bytes::from(buf)), (Some(file), left))))
            })
            .boxed()
        }
    }
}

async fn upload<B>(
    blobs: &Blobs,
    ns: &Namespace,
    token: &Token,
    size: u64,
    content_type: &str,
    open_form: bool,
    req: Request<B>,
) -> Response<HyperOutgoingBody>
where
    B: hyper::body::Body<Data = Bytes> + Unpin,
{
    let h = req.headers();
    // Refused before any byte of the body is read.
    if h.contains_key(hyper::header::TRANSFER_ENCODING) {
        return refuse(
            StatusCode::BAD_REQUEST,
            "an upload is sent with Content-Length, not chunked\n",
        );
    }
    let length = h
        .get(hyper::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if length != Some(size) {
        crate::metrics::blob_node_link(blobs.labels(), "wrong_size");
        return refuse(
            StatusCode::BAD_REQUEST,
            "this link takes a body of another size\n",
        );
    }
    let types: Vec<&hyper::header::HeaderValue> =
        h.get_all(hyper::header::CONTENT_TYPE).iter().collect();
    if types.len() != 1 || types[0].as_bytes() != content_type.as_bytes() {
        crate::metrics::blob_node_link(blobs.labels(), "wrong_size");
        return refuse(
            StatusCode::BAD_REQUEST,
            "this link takes another Content-Type\n",
        );
    }
    // One body at a time for a key on this node: a link sent again while
    // its first body is still arriving is refused, not spooled twice.
    let Some(_receiving) = blobs.receive(ns, &token.key) else {
        crate::metrics::blob_node_link(blobs.labels(), "busy");
        return refuse(
            StatusCode::CONFLICT,
            "an upload of this file is already under way; retry once it has ended\n",
        );
    };
    // Everything from here, the commit included, ends by the link's expiry
    // plus the grace: dropped then, the spool and its budget go with it.
    let deadline_ms = token.expires_at_ms.saturating_add(UPLOAD_GRACE_MS);
    let left = Duration::from_millis(deadline_ms.saturating_sub(now_ms()));
    let req_body = req.into_body();
    match tokio::time::timeout(
        left,
        receive(
            blobs,
            ns,
            &token.key,
            size,
            content_type,
            open_form,
            req_body,
        ),
    )
    .await
    {
        Ok(answer) => answer,
        Err(_) => refuse(
            StatusCode::REQUEST_TIMEOUT,
            "the upload ran past its link's time\n",
        ),
    }
}

/// Why an upload's body was refused while it arrived.
enum Refused {
    /// Nothing for [`UPLOAD_IDLE`], or slower on average than
    /// [`UPLOAD_MIN_RATE`] once [`UPLOAD_RATE_GRACE`] has passed.
    Slow,
    WrongBody,
    Unavailable,
}

/// When an upload that started at `start` and has `got` bytes must have
/// sent its next: within [`UPLOAD_IDLE`] of now, and soon enough to keep
/// its average at [`UPLOAD_MIN_RATE`] after [`UPLOAD_RATE_GRACE`].
fn next_frame_by(start: Instant, got: u64) -> Instant {
    let credit = Duration::from_millis(got.saturating_mul(1_000) / UPLOAD_MIN_RATE);
    (Instant::now() + UPLOAD_IDLE).min(start + UPLOAD_RATE_GRACE + credit)
}

/// Reads exactly `size` bytes of `body` into a new spool, then commits it
/// as `key` if no file has that key.
async fn receive<B>(
    blobs: &Blobs,
    ns: &Namespace,
    key: &str,
    size: u64,
    content_type: &str,
    open_form: bool,
    mut body: B,
) -> Response<HyperOutgoingBody>
where
    B: hyper::body::Body<Data = Bytes> + Unpin,
{
    match blobs.head(ns, key).await {
        Ok(None) => {}
        Ok(Some(_)) => {
            crate::metrics::blob_node_link(blobs.labels(), "exists");
            return refuse(StatusCode::PRECONDITION_FAILED, "the file exists\n");
        }
        Err(_) => {
            return refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "the file cannot be written now; retry\n",
            );
        }
    }
    // The whole body's size is held from the spool budgets before any of
    // it is read.
    let spool = match blobs.spool(ns, content_type, Some(size)).await {
        Ok(s) => s,
        Err(BlobError::QuotaExceeded) => return over_quota(),
        Err(_) => {
            return refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "the file cannot be written now; retry\n",
            );
        }
    };
    let start = Instant::now();
    let received = async {
        let mut got = 0u64;
        loop {
            let Ok(frame) = tokio::time::timeout_at(next_frame_by(start, got), body.frame()).await
            else {
                return Err(Refused::Slow);
            };
            let Some(frame) = frame else {
                break;
            };
            let Ok(frame) = frame else {
                return Err(Refused::WrongBody);
            };
            let Ok(data) = frame.into_data() else {
                // Trailers: an upload has none.
                return Err(Refused::WrongBody);
            };
            got += data.len() as u64;
            if got > size {
                return Err(Refused::WrongBody);
            }
            if spool.append(data).await.is_err() {
                return Err(Refused::Unavailable);
            }
        }
        if got == size {
            Ok(())
        } else {
            Err(Refused::WrongBody)
        }
    }
    .await;
    if let Err(why) = received {
        spool.abandon();
        return match why {
            Refused::Slow => {
                crate::metrics::blob_node_link(blobs.labels(), "slow");
                refuse(
                    StatusCode::REQUEST_TIMEOUT,
                    "the upload's body stopped arriving, or arrived too slowly\n",
                )
            }
            Refused::WrongBody => {
                crate::metrics::blob_node_link(blobs.labels(), "wrong_size");
                refuse(
                    StatusCode::BAD_REQUEST,
                    "the upload's body is not the one this link takes\n",
                )
            }
            Refused::Unavailable => refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "the file cannot be written now; retry\n",
            ),
        };
    }
    let spooled = match spool.finish().await {
        Ok(s) => s,
        Err(_) => {
            return refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "the file cannot be written now; retry\n",
            );
        }
    };
    // The body may have taken an hour, and files may be encrypted since.
    if let Some(no) = refused_now(blobs, open_form).await {
        return no;
    }
    let write = Write {
        content_type: content_type.to_owned(),
        condition: Condition::Absent,
    };
    match blobs
        .commit(ns, key, spooled, write, &super::host::Gate::Free)
        .await
    {
        Ok(_) => {
            crate::metrics::blob_node_link(blobs.labels(), "ok");
            refuse(StatusCode::CREATED, "created\n")
        }
        Err(BlobError::Conflict) => {
            crate::metrics::blob_node_link(blobs.labels(), "exists");
            refuse(StatusCode::PRECONDITION_FAILED, "the file exists\n")
        }
        Err(BlobError::QuotaExceeded) => over_quota(),
        Err(BlobError::TooLarge) => refuse(StatusCode::PAYLOAD_TOO_LARGE, "too large\n"),
        Err(_) => refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "the file cannot be written now; retry\n",
        ),
    }
}
