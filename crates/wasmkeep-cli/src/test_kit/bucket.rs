//! The test kit's bucket: what a node, `deploy` and the commands use of S3, in memory, on
//! 127.0.0.1. It holds one write back when asked to, so that a node can be killed before
//! that lands, or after.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use anyhow::Context as _;
use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use hyper::body::Incoming;
use hyper::{Method, Request, Response, StatusCode};
use sha2::{Digest as _, Sha256};
use tokio::sync::{mpsc, oneshot};

use super::{BUCKET, REGION, asked_for_proof, proof};

/// A page of a listing, as S3 has it.
const PAGE: usize = 1_000;

#[derive(Debug, Clone)]
struct Object {
    body: Bytes,
    /// Of the content, as S3's is: the same bytes written again have the same.
    etag: String,
    modified: chrono::DateTime<chrono::Utc>,
    /// The headers it was stored with that a GET gives back.
    headers: Vec<(String, String)>,
}

#[derive(Default)]
struct Objects {
    by_key: BTreeMap<String, Object>,
    uploads: HashMap<String, Upload>,
    next_upload: u64,
}

struct Upload {
    key: String,
    headers: Vec<(String, String)>,
    parts: BTreeMap<u32, Bytes>,
}

/// What the bucket held at a moment ([`Server::contents`]).
#[derive(Debug, Clone)]
pub struct Contents(BTreeMap<String, Object>);

/// At which write the node is to die: a segment of an actor's history.
#[derive(Debug, Clone)]
pub struct Trap {
    /// A history folder ending in `/`, or an exact key for a command test.
    pub folder: String,
    /// How many such writes go by first.
    pub skip: u64,
    /// Once the write is in the bucket, or before.
    pub landed: bool,
}

/// The write that a [`Trap`] waited for is there. The bucket answers nothing for it, and
/// stores it or not, whatever becomes of the sender: `dead` says that the node is.
#[derive(Debug)]
pub struct Sprung {
    /// The key of the write.
    pub key: String,
    pub dead: oneshot::Sender<()>,
}

/// The server.
pub struct Server {
    secret: String,
    addr: SocketAddr,
    objects: Mutex<Objects>,
    trap: Mutex<Option<Trap>>,
    /// The keys of the segments that were sent and not refused, in order ([`Self::saves`]).
    saves: Mutex<Vec<String>>,
    sprung: mpsc::UnboundedSender<Sprung>,
}

impl std::fmt::Debug for Server {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Server")
            .field("addr", &self.addr)
            .finish_non_exhaustive()
    }
}

fn lock<T>(what: &Mutex<T>) -> MutexGuard<'_, T> {
    what.lock().unwrap_or_else(PoisonError::into_inner)
}

type Reply = Response<Full<Bytes>>;

/// Why a request has no answer: its node is dead. The connection closes.
#[derive(Debug, thiserror::Error)]
#[error("the node that sent this is dead")]
struct Unanswered;

impl Server {
    /// Serves an empty bucket on the current runtime. The receiver gets what springs a trap.
    ///
    /// # Errors
    /// No port could be bound.
    pub async fn start(
        secret: String,
    ) -> anyhow::Result<(Arc<Self>, mpsc::UnboundedReceiver<Sprung>)> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .context("binding the test kit's bucket")?;
        let (sprung, springs) = mpsc::unbounded_channel();
        let server = Arc::new(Self {
            secret,
            addr: listener.local_addr()?,
            objects: Mutex::default(),
            trap: Mutex::default(),
            saves: Mutex::default(),
            sprung,
        });
        let serving = Arc::clone(&server);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    // Out of file descriptors, say: the next one may work.
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    continue;
                };
                let server = Arc::clone(&serving);
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |request| {
                        let server = Arc::clone(&server);
                        // A task of its own: a write goes on when its sender is gone.
                        async move {
                            tokio::spawn(async move { server.answer(request).await })
                                .await
                                .unwrap_or(Err(Unanswered))
                        }
                    });
                    let io = hyper_util::rt::TokioIo::new(stream);
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .await;
                });
            }
        });
        Ok((server, springs))
    }

    /// The port on 127.0.0.1.
    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// The `AWS_*` variables that open this bucket, for a command such as `deploy`.
    pub fn settings(&self) -> [(&'static str, String); 5] {
        [
            ("AWS_ACCESS_KEY_ID", BUCKET.to_owned()),
            ("AWS_SECRET_ACCESS_KEY", self.secret.clone()),
            ("AWS_REGION", REGION.to_owned()),
            ("AWS_ENDPOINT", format!("http://{}", self.addr)),
            ("AWS_ALLOW_HTTP", "true".to_owned()),
        ]
    }

    /// Sets the trap, or takes it away. What was set before.
    pub fn trap(&self, trap: Option<Trap>) -> Option<Trap> {
        std::mem::replace(&mut *lock(&self.trap), trap)
    }

    /// The keys of the segments that were sent since this was asked last, those that
    /// sprang a trap too.
    pub fn saves(&self) -> Vec<String> {
        std::mem::take(&mut *lock(&self.saves))
    }

    /// How many of them there are so far.
    pub fn saved(&self) -> usize {
        lock(&self.saves).len()
    }

    /// What it holds now: to go back to.
    pub fn contents(&self) -> Contents {
        Contents(lock(&self.objects).by_key.clone())
    }

    /// Holds that again, and nothing else. No node may run.
    pub fn go_back(&self, to: &Contents) {
        let mut objects = lock(&self.objects);
        objects.by_key.clone_from(&to.0);
        objects.uploads.clear();
    }

    /// The trap, if this write springs it. Once.
    fn springs(&self, key: &str) -> Option<Trap> {
        let segment = |rest: &str| rest.starts_with("wal/") || rest.contains("/wal/");
        if segment(key) {
            lock(&self.saves).push(key.to_owned());
        }
        let here = |trap: &mut Trap| {
            let mine = key == trap.folder || key.strip_prefix(&trap.folder).is_some_and(segment);
            let now = mine && trap.skip == 0;
            trap.skip -= u64::from(mine && !now);
            now
        };
        lock(&self.trap).take_if(here)
    }

    /// Reports the write and waits until its node is dead.
    async fn dies(&self, key: &str) -> Unanswered {
        let (dead, died) = oneshot::channel();
        let _ = self.sprung.send(Sprung {
            key: key.to_owned(),
            dead,
        });
        let _ = died.await;
        Unanswered
    }

    async fn answer(&self, request: Request<Incoming>) -> Result<Reply, Unanswered> {
        let (head, body) = request.into_parts();
        let query = Query::of(head.uri.query().unwrap_or(""));
        let header = |name: &str| head.headers.get(name).and_then(|v| v.to_str().ok());
        // Whoever has another key is another program: also a node that `AWS_ENDPOINT`
        // brought here, with the leases of a cluster.
        if self.signature(&head, &query).as_deref() != signed_with(header("authorization")) {
            return Ok(error(StatusCode::FORBIDDEN, "SignatureDoesNotMatch"));
        }
        let path = decoded(head.uri.path());
        let Some(key) = path
            .strip_prefix(&format!("/{BUCKET}"))
            .and_then(|rest| rest.is_empty().then_some("").or(rest.strip_prefix('/')))
        else {
            return Ok(error(StatusCode::NOT_FOUND, "NoSuchBucket"));
        };
        // Cut while it was sent: it is no request.
        let body = body.collect().await.map_err(|_| Unanswered)?.to_bytes();
        let conditions = Conditions {
            matches: header("if-match"),
            none_matches: header("if-none-match"),
        };
        Ok(match (&head.method, key) {
            (&Method::GET, "") => self.list(&query),
            (&Method::POST, "") if query.has("delete") => self.delete_many(&body),
            (&Method::GET | &Method::HEAD, key) => {
                if let Some(nonce) = asked_for_proof(key) {
                    return Ok(reply(StatusCode::OK, proof(&self.secret, nonce)));
                }
                self.get(
                    key,
                    &conditions,
                    header("range"),
                    head.method == Method::HEAD,
                )
            }
            (&Method::POST, key) if query.has("uploads") => {
                let mut objects = lock(&self.objects);
                objects.next_upload += 1;
                let id = objects.next_upload.to_string();
                let upload = Upload {
                    key: key.to_owned(),
                    headers: stored_headers(&head.headers),
                    parts: BTreeMap::new(),
                };
                objects.uploads.insert(id.clone(), upload);
                let root = "InitiateMultipartUploadResult";
                xml(root, &format!("<UploadId>{id}</UploadId>"))
            }
            (&Method::PUT, _) if query.has("uploadId") => self.part(&query, body),
            (&Method::POST, key) => self.complete(key, &query, &conditions),
            (&Method::DELETE, _) if query.has("uploadId") => {
                let id = query.get("uploadId").unwrap_or_default();
                lock(&self.objects).uploads.remove(&id);
                empty(StatusCode::NO_CONTENT)
            }
            (&Method::DELETE, key) => {
                let mut objects = lock(&self.objects);
                if conditions.matches.is_some() && !conditions.hold(objects.by_key.get(key)) {
                    return Ok(precondition_failed());
                }
                objects.by_key.remove(key);
                empty(StatusCode::NO_CONTENT)
            }
            (&Method::PUT, key) => {
                if let Some(from) = header("x-amz-copy-source") {
                    return Ok(self.copy(&decoded(from), key));
                }
                // One that is refused is no save.
                if !conditions.hold(lock(&self.objects).by_key.get(key)) {
                    return Ok(precondition_failed());
                }
                let trap = self.springs(key);
                if trap.as_ref().is_some_and(|trap| !trap.landed) {
                    return Err(self.dies(key).await);
                }
                let answer = self.put(key, body, stored_headers(&head.headers), &conditions);
                if trap.is_some() {
                    return Err(self.dies(key).await);
                }
                answer
            }
            _ => error(StatusCode::NOT_IMPLEMENTED, "NotImplemented"),
        })
    }

    /// The signature that this request has if this bucket's secret made it (AWS Signature
    /// Version 4, in the header).
    fn signature(&self, head: &hyper::http::request::Parts, query: &Query) -> Option<String> {
        let header = |name: &str| head.headers.get(name).and_then(|v| v.to_str().ok());
        let given = header("authorization")?;
        let date = header("x-amz-date")?;
        let day = date.get(..8)?;
        let scope = format!("{day}/{REGION}/s3/aws4_request");
        if field(given, "Credential")? != format!("{BUCKET}/{scope}") {
            return None;
        }
        let names = field(given, "SignedHeaders")?;
        let lines = names
            .split(';')
            .map(|name| Some(format!("{name}:{}\n", header(name)?.trim())));
        let headers: String = lines.collect::<Option<_>>()?;
        let mut pairs: Vec<String> = query
            .0
            .iter()
            .map(|(name, value)| format!("{}={}", encoded(name), encoded(value)))
            .collect();
        pairs.sort();
        let canonical = format!(
            "{}\n{}\n{}\n{headers}\n{names}\n{}",
            head.method,
            head.uri.path(),
            pairs.join("&"),
            header("x-amz-content-sha256")?
        );
        let digest = Sha256::digest(canonical.as_bytes());
        let to_sign = format!("AWS4-HMAC-SHA256\n{date}\n{scope}\n{digest:x}");
        let secret = format!("AWS4{}", self.secret).into_bytes();
        let key = [day, REGION, "s3", "aws4_request"]
            .iter()
            .fold(secret, |key, part| hmac(&key, part.as_bytes()));
        let signed = hmac(&key, to_sign.as_bytes());
        Some(signed.iter().map(|b| format!("{b:02x}")).collect())
    }

    fn put(
        &self,
        key: &str,
        body: Bytes,
        headers: Vec<(String, String)>,
        conditions: &Conditions<'_>,
    ) -> Reply {
        let mut objects = lock(&self.objects);
        if !conditions.hold(objects.by_key.get(key)) {
            return precondition_failed();
        }
        let object = Object::new(body, headers);
        let etag = object.etag.clone();
        objects.by_key.insert(key.to_owned(), object);
        with(empty(StatusCode::OK), "etag", &etag)
    }

    fn get(
        &self,
        key: &str,
        conditions: &Conditions<'_>,
        range: Option<&str>,
        head: bool,
    ) -> Reply {
        let objects = lock(&self.objects);
        let Some(object) = objects.by_key.get(key) else {
            return error(StatusCode::NOT_FOUND, "NoSuchKey");
        };
        if conditions.none_matches == Some(object.etag.as_str()) {
            return empty(StatusCode::NOT_MODIFIED);
        }
        if conditions.matches.is_some_and(|m| m != object.etag) {
            return precondition_failed();
        }
        let whole = object.body.len();
        let asked = range.and_then(|range| asked_range(range, whole));
        if range.is_some() && asked.is_none() {
            return error(StatusCode::RANGE_NOT_SATISFIABLE, "InvalidRange");
        }
        let (from, to) = asked.unwrap_or((0, whole));
        // The answer to a HEAD has the length of what a GET would give.
        let mut answer = reply(StatusCode::OK, object.body.slice(from..to));
        if head {
            answer = with(empty(StatusCode::OK), "content-length", &whole.to_string());
        } else if asked.is_some() {
            *answer.status_mut() = StatusCode::PARTIAL_CONTENT;
            let part = format!("bytes {from}-{}/{whole}", to.saturating_sub(1));
            answer = with(answer, "content-range", &part);
        }
        for (name, value) in &object.headers {
            answer = with(answer, name, value);
        }
        let modified = object.modified.format("%a, %d %b %Y %H:%M:%S GMT");
        let answer = with(answer, "last-modified", &modified.to_string());
        with(answer, "etag", &object.etag)
    }

    fn copy(&self, from: &str, to: &str) -> Reply {
        let mut objects = lock(&self.objects);
        let from = from
            .trim_start_matches('/')
            .strip_prefix(&format!("{BUCKET}/"));
        let Some(object) = from.and_then(|from| objects.by_key.get(from)) else {
            return error(StatusCode::NOT_FOUND, "NoSuchKey");
        };
        let copy = Object::new(object.body.clone(), object.headers.clone());
        let said = format!(
            "<LastModified>{}</LastModified><ETag>{}</ETag>",
            listed_date(copy.modified),
            escaped(&copy.etag)
        );
        objects.by_key.insert(to.to_owned(), copy);
        xml("CopyObjectResult", &said)
    }

    fn delete_many(&self, body: &[u8]) -> Reply {
        let asked = String::from_utf8_lossy(body);
        let mut said = String::new();
        let mut objects = lock(&self.objects);
        for key in tags(&asked, "Key") {
            objects.by_key.remove(&unescaped(key));
            said.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
        }
        xml("DeleteResult", &said)
    }

    fn part(&self, query: &Query, body: Bytes) -> Reply {
        let mut objects = lock(&self.objects);
        let id = query.get("uploadId").unwrap_or_default();
        let number = query.get("partNumber").and_then(|n| n.parse().ok());
        let (Some(upload), Some(number)) = (objects.uploads.get_mut(&id), number) else {
            return error(StatusCode::NOT_FOUND, "NoSuchUpload");
        };
        let etag = etag_of(&body);
        upload.parts.insert(number, body);
        with(empty(StatusCode::OK), "etag", &etag)
    }

    /// All its parts, in order: the one client here sends each once.
    fn complete(&self, key: &str, query: &Query, conditions: &Conditions<'_>) -> Reply {
        let mut objects = lock(&self.objects);
        let id = query.get("uploadId").unwrap_or_default();
        if !objects.uploads.get(&id).is_some_and(|u| u.key == key) {
            return error(StatusCode::NOT_FOUND, "NoSuchUpload");
        }
        if !conditions.hold(objects.by_key.get(key)) {
            return precondition_failed();
        }
        let Some(upload) = objects.uploads.remove(&id) else {
            return error(StatusCode::NOT_FOUND, "NoSuchUpload");
        };
        let parts: Vec<Bytes> = upload.parts.into_values().collect();
        let object = Object::new(parts.concat().into(), upload.headers);
        let said = format!("<ETag>{}</ETag>", escaped(&object.etag));
        objects.by_key.insert(key.to_owned(), object);
        xml("CompleteMultipartUploadResult", &said)
    }

    fn list(&self, query: &Query) -> Reply {
        let prefix = query.get("prefix").unwrap_or_default();
        let after = query
            .get("continuation-token")
            .or_else(|| query.get("start-after"))
            .unwrap_or_default();
        let most = query.get("max-keys").and_then(|n| n.parse().ok());
        let most = most.unwrap_or(PAGE).min(PAGE);
        let delimiter = query.get("delimiter").filter(|d| !d.is_empty());
        let objects = lock(&self.objects);
        let (mut contents, mut folders) = (String::new(), BTreeSet::new());
        let (mut count, mut last, mut more) = (0, String::new(), false);
        for (key, object) in objects.by_key.range(prefix.clone()..) {
            let Some(rest) = key.strip_prefix(&prefix) else {
                break;
            };
            let folder = delimiter
                .as_ref()
                .and_then(|d| Some(format!("{prefix}{}{d}", rest.split_once(d.as_str())?.0)));
            // A folder that a page before this one named is behind it whole.
            let known = folder.as_ref().is_some_and(|f| folders.contains(f));
            let behind = folder.as_ref().map_or(*key <= after, |f| {
                *f <= after || (after.starts_with(f.as_str()) && *key <= after)
            });
            if known || behind {
                continue;
            }
            if count == most {
                more = true;
                break;
            }
            count += 1;
            last = folder.clone().unwrap_or_else(|| key.clone());
            if let Some(folder) = folder {
                folders.insert(folder);
                continue;
            }
            contents.push_str(&format!(
                "<Contents><Key>{}</Key><Size>{}</Size><LastModified>{}</LastModified>\
                 <ETag>{}</ETag></Contents>",
                escaped(key),
                object.body.len(),
                listed_date(object.modified),
                escaped(&object.etag)
            ));
        }
        for folder in folders {
            let folder = escaped(&folder);
            contents.push_str(&format!(
                "<CommonPrefixes><Prefix>{folder}</Prefix></CommonPrefixes>"
            ));
        }
        contents.push_str(&format!("<IsTruncated>{more}</IsTruncated>"));
        if more {
            let token = escaped(&last);
            contents.push_str(&format!(
                "<NextContinuationToken>{token}</NextContinuationToken>"
            ));
        }
        xml("ListBucketResult", &contents)
    }
}

impl Object {
    fn new(body: Bytes, headers: Vec<(String, String)>) -> Self {
        Self {
            etag: etag_of(&body),
            body,
            modified: chrono::DateTime::from(std::time::SystemTime::now()),
            headers,
        }
    }
}

struct Conditions<'a> {
    matches: Option<&'a str>,
    none_matches: Option<&'a str>,
}
impl Conditions<'_> {
    /// Whether a write may take the place of `now`.
    fn hold(&self, now: Option<&Object>) -> bool {
        let matches = self
            .matches
            .is_none_or(|etag| now.is_some_and(|o| o.etag == etag));
        matches && (self.none_matches.is_none() || now.is_none())
    }
}

/// `name=value` of an `Authorization` header.
fn field<'a>(given: &'a str, name: &str) -> Option<&'a str> {
    let (_, rest) = given.split_once(&format!("{name}="))?;
    rest.split(',').next().map(str::trim)
}

/// The signature that it says, never an empty one.
fn signed_with(given: Option<&str>) -> Option<&str> {
    given
        .and_then(|given| field(given, "Signature"))
        .or(Some(""))
}

fn hmac(key: &[u8], message: &[u8]) -> Vec<u8> {
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key);
    ring::hmac::sign(&key, message).as_ref().to_vec()
}

fn encoded(text: &str) -> String {
    text.bytes()
        .map(|b| match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                char::from(b).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

fn etag_of(body: &[u8]) -> String {
    let digest = format!("{:x}", Sha256::digest(body));
    format!("\"{}\"", digest.get(..32).unwrap_or(&digest))
}

fn stored_headers(headers: &hyper::HeaderMap) -> Vec<(String, String)> {
    let kept = |name: &str| {
        name.starts_with("x-amz-meta-")
            || matches!(
                name,
                "content-type"
                    | "content-disposition"
                    | "content-encoding"
                    | "content-language"
                    | "cache-control"
            )
    };
    headers
        .iter()
        .filter(|(name, _)| kept(name.as_str()))
        .filter_map(|(name, value)| Some((name.to_string(), value.to_str().ok()?.to_owned())))
        .collect()
}

/// `bytes=FROM-TO`, `FROM-` and `-LAST`, as from and up to; `None`: outside of it.
fn asked_range(range: &str, whole: usize) -> Option<(usize, usize)> {
    let (from, to) = range.strip_prefix("bytes=")?.split_once('-')?;
    let (from, to) = match (from.parse::<usize>(), to.parse::<usize>()) {
        (Ok(from), Ok(to)) => (from, to.saturating_add(1).min(whole)),
        (Ok(from), Err(_)) => (from, whole),
        (Err(_), Ok(last)) => (whole.saturating_sub(last), whole),
        _ => return None,
    };
    (from < to).then_some((from, to))
}

fn listed_date(at: chrono::DateTime<chrono::Utc>) -> String {
    at.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

struct Query(Vec<(String, String)>);
impl Query {
    fn of(raw: &str) -> Self {
        let pairs = raw.split('&').filter(|p| !p.is_empty());
        let pair = |p: &str| {
            let (name, value) = p.split_once('=').unwrap_or((p, ""));
            (decoded(name), decoded(value))
        };
        Self(pairs.map(pair).collect())
    }
    fn get(&self, name: &str) -> Option<String> {
        let found = self.0.iter().find(|(n, _)| n == name)?;
        Some(found.1.clone())
    }
    fn has(&self, name: &str) -> bool {
        self.0.iter().any(|(n, _)| n == name)
    }
}

/// `%XX` as its byte; anything else as it is.
fn decoded(text: &str) -> String {
    let mut out = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let [first, tail @ ..] = rest {
        let coded = (*first == b'%')
            .then(|| tail.get(..2))
            .flatten()
            .and_then(|two| u8::from_str_radix(std::str::from_utf8(two).ok()?, 16).ok());
        out.push(coded.unwrap_or(*first));
        rest = tail
            .get(if coded.is_some() { 2 } else { 0 }..)
            .unwrap_or(&[]);
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn escaped(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn unescaped(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

/// What stands between each `<name>` and its end.
fn tags<'a>(text: &'a str, name: &str) -> Vec<&'a str> {
    let (open, close) = (format!("<{name}>"), format!("</{name}>"));
    text.split(&open)
        .skip(1)
        .filter_map(|rest| Some(rest.split_once(&close)?.0))
        .collect()
}

fn reply(status: StatusCode, body: impl Into<Bytes>) -> Reply {
    let mut reply = Response::new(Full::new(body.into()));
    *reply.status_mut() = status;
    reply
}

fn empty(status: StatusCode) -> Reply {
    reply(status, Bytes::new())
}

fn with(mut reply: Reply, name: &str, value: &str) -> Reply {
    let name = hyper::header::HeaderName::from_bytes(name.as_bytes());
    if let (Ok(name), Ok(value)) = (name, value.parse()) {
        reply.headers_mut().insert(name, value);
    }
    reply
}

fn xml(root: &str, inside: &str) -> Reply {
    let body = format!("<{root}>{inside}</{root}>");
    with(
        reply(StatusCode::OK, body),
        "content-type",
        "application/xml",
    )
}

fn error(status: StatusCode, code: &str) -> Reply {
    let body = format!("<Error><Code>{code}</Code><Message>{code}</Message></Error>");
    reply(status, body)
}

fn precondition_failed() -> Reply {
    error(StatusCode::PRECONDITION_FAILED, "PreconditionFailed")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use futures_util::{StreamExt as _, TryStreamExt as _};
    use object_store::path::Path;
    use object_store::{
        Attribute, Attributes, GetOptions, GetRange, ObjectStore, ObjectStoreExt as _, PutMode,
        PutOptions, UpdateVersion, WriteMultipart,
    };

    use super::*;
    use crate::test_kit::{KitBucket, handoff};

    async fn opened() -> (
        Arc<Server>,
        mpsc::UnboundedReceiver<Sprung>,
        Arc<dyn ObjectStore>,
    ) {
        let (server, springs) = Server::start("a-secret".into()).await.unwrap();
        let line = handoff(server.port(), "a-secret");
        let kit = tokio::task::spawn_blocking(move || KitBucket::open(&line).unwrap());
        let store = kit.await.unwrap().watched().unwrap().once;
        (server, springs, store)
    }

    /// Asked by the client that every node has, beside the one in memory.
    #[tokio::test(flavor = "multi_thread")]
    async fn it_answers_as_a_bucket_does() {
        let (_server, _springs, kit) = opened().await;
        let memory: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut told = Vec::new();
        for store in [&kit, &memory] {
            let mut said: Vec<String> = Vec::new();
            let odd = Path::from("a/b c&<d>%é");
            let first = store.put(&odd, "one".into()).await.unwrap();
            let create = PutOptions::from(PutMode::Create);
            let again = store.put_opts(&odd, "two".into(), create.clone()).await;
            said.push(format!(
                "{}",
                matches!(again, Err(object_store::Error::AlreadyExists { .. }))
            ));
            let update = |e_tag: Option<String>| {
                let version = None;
                PutOptions::from(PutMode::Update(UpdateVersion { e_tag, version }))
            };
            let right = update(first.e_tag.clone());
            store.put_opts(&odd, "two!".into(), right).await.unwrap();
            let stale = store
                .put_opts(&odd, "three".into(), update(first.e_tag))
                .await;
            said.push(format!(
                "{}",
                matches!(stale, Err(object_store::Error::Precondition { .. }))
            ));
            for range in [
                GetRange::Bounded(1..3),
                GetRange::Offset(2),
                GetRange::Suffix(1),
            ] {
                let options = GetOptions {
                    range: Some(range),
                    ..Default::default()
                };
                let got = store.get_opts(&odd, options).await.unwrap();
                said.push(format!("{:?} {:?}", got.range.clone(), got.bytes().await));
            }
            said.push(format!("{}", store.head(&odd).await.unwrap().size));
            let missing = store.get(&Path::from("none")).await;
            said.push(format!(
                "{}",
                matches!(missing, Err(object_store::Error::NotFound { .. }))
            ));
            // More than a page, in folders and beside them.
            let puts = (0..1_203).map(|n| {
                let key = Path::from(format!("many/{:02}/{n}", n % 7));
                async move { store.put(&key, "x".into()).await }
            });
            // Listing needs more than a page, not one socket per object.
            futures_util::stream::iter(puts)
                .buffer_unordered(32)
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            store.put(&Path::from("many/z"), "x".into()).await.unwrap();
            let many = Path::from("many");
            let listed: Vec<_> = store.list(Some(&many)).try_collect().await.unwrap();
            let mut keys: Vec<_> = listed.iter().map(|m| m.location.to_string()).collect();
            keys.sort();
            said.push(keys.join(" "));
            let after = Path::from("many/05/9");
            let rest = store.list_with_offset(Some(&many), &after);
            said.push(format!(
                "{}",
                rest.try_collect::<Vec<_>>().await.unwrap().len()
            ));
            let folders = store.list_with_delimiter(Some(&many)).await.unwrap();
            said.push(format!("{:?}", folders.common_prefixes));
            said.push(format!("{}", folders.objects.len()));
            // Large, in parts, with what it is stored as.
            let kind = Attributes::from_iter([(Attribute::ContentType, "a/b")]);
            let upload = store.put_multipart_opts(&many, kind.into()).await.unwrap();
            let mut upload = WriteMultipart::new_with_chunk_size(upload, 5 << 20);
            upload.write(&vec![7; 12 << 20]);
            upload.finish().await.unwrap();
            let got = store.get(&many).await.unwrap();
            said.push(format!("{:?}", got.attributes));
            said.push(format!(
                "{}",
                got.bytes().await.unwrap() == vec![7; 12 << 20]
            ));
            store.copy(&many, &Path::from("copy")).await.unwrap();
            said.push(format!(
                "{}",
                store.head(&Path::from("copy")).await.unwrap().size
            ));
            let all = listed.into_iter().map(|m| Ok(m.location));
            let gone = store.delete_stream(Box::pin(futures_util::stream::iter(all)));
            said.push(format!(
                "{}",
                gone.try_collect::<Vec<_>>().await.unwrap().len()
            ));
            store.delete(&odd).await.unwrap();
            let left: Vec<_> = store.list(None).try_collect().await.unwrap();
            said.push(format!("{}", left.len()));
            told.push(said);
        }
        assert_eq!(told[0], told[1]);
    }

    /// A node with the leases of a cluster, on this port by `AWS_ENDPOINT`: whatever its
    /// credentials are, it reads and writes nothing.
    #[tokio::test]
    async fn a_request_that_its_secret_did_not_sign_is_refused() {
        let (server, _springs) = Server::start("a-secret".into()).await.unwrap();
        let endpoint = format!("http://127.0.0.1:{}", server.port());
        let client = |id: &str, secret: &str, region: &str| {
            object_store::aws::AmazonS3Builder::new()
                .with_bucket_name(BUCKET)
                .with_endpoint(&endpoint)
                .with_allow_http(true)
                .with_region(region)
                .with_access_key_id(id)
                .with_secret_access_key(secret)
                .build()
                .unwrap()
        };
        let key = Path::from("nodes/a");
        let right = client(BUCKET, "a-secret", REGION);
        right.put(&key, "1".into()).await.unwrap();
        for other in [
            client(BUCKET, "another", REGION),
            client("another", "a-secret", REGION),
            client(BUCKET, "a-secret", "eu-west-1"),
            client(BUCKET, "", REGION),
        ] {
            assert!(other.put(&key, "2".into()).await.is_err());
            assert!(other.get(&key).await.is_err());
            assert!(other.delete(&key).await.is_err());
            let listed = other.list(None).try_collect::<Vec<_>>().await;
            assert!(listed.is_err());
        }
        let unsigned = reqwest::get(format!("{endpoint}/{BUCKET}/nodes/a")).await;
        assert_eq!(unsigned.unwrap().status(), 403);
        let kept = right.get(&key).await.unwrap().bytes().await.unwrap();
        assert_eq!(&kept[..], b"1");
    }

    /// The write is there after a death that waited for it, and not after one that did not;
    /// the sender gets no answer. Another key, or a snapshot, springs nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_trap_springs_at_one_write() {
        for landed in [false, true] {
            let (server, mut springs, store) = opened().await;
            let folder = "state/h/x/".to_owned();
            assert!(
                server
                    .trap(Some(Trap {
                        folder,
                        skip: 0,
                        landed
                    }))
                    .is_none()
            );
            for other in ["state/h/x/snapshot/1", "state/h/y/wal/1", "state/h/x"] {
                store.put(&Path::from(other), "1".into()).await.unwrap();
            }
            // Nor does one that the bucket refuses.
            let version = UpdateVersion {
                e_tag: Some("\"other\"".into()),
                version: None,
            };
            let refused = PutOptions::from(PutMode::Update(version));
            let key = Path::from("state/h/x/wal/0");
            let refused = store.put_opts(&key, "1".into(), refused);
            assert!(refused.await.is_err());
            let key = Path::from("state/h/x/wal/1");
            let sending = {
                let (store, key) = (Arc::clone(&store), key.clone());
                tokio::spawn(async move { store.put(&key, "1".into()).await })
            };
            let sprung = springs.recv().await.unwrap();
            assert_eq!(store.head(&key).await.is_ok(), landed);
            assert!(!sending.is_finished());
            sprung.dead.send(()).unwrap();
            assert!(sending.await.unwrap().is_err());
            assert_eq!(store.head(&key).await.is_ok(), landed);
            assert!(server.trap(None).is_none(), "it springs once");
            assert_eq!(sprung.key, key.as_ref());
            store.put(&key, "2".into()).await.unwrap();
        }
    }

    /// The third write of any actor; then the bucket as it was before them.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_trap_counts_and_the_bucket_goes_back() {
        let (server, mut springs, store) = opened().await;
        store.put(&Path::from("a"), "1".into()).await.unwrap();
        let before = server.contents();
        server.trap(Some(Trap {
            folder: "state/h/".into(),
            skip: 2,
            landed: true,
        }));
        for key in ["state/h/x/wal/1", "state/h/y/wal/1", "state/h/y/snapshot/1"] {
            store.put(&Path::from(key), "1".into()).await.unwrap();
        }
        let sending = {
            let store = Arc::clone(&store);
            tokio::spawn(async move { store.put(&"state/h/x/wal/2".into(), "1".into()).await })
        };
        let sprung = springs.recv().await.unwrap();
        assert_eq!(sprung.key, "state/h/x/wal/2");
        sprung.dead.send(()).unwrap();
        assert!(sending.await.unwrap().is_err());
        let saves = ["state/h/x/wal/1", "state/h/y/wal/1", "state/h/x/wal/2"];
        assert_eq!(server.saves(), saves);
        assert!(server.saves().is_empty());
        server.go_back(&before);
        let left: Vec<_> = store.list(None).try_collect().await.unwrap();
        assert_eq!(left.len(), 1);
    }
}
