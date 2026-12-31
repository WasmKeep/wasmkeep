//! A small S3 server with one bucket, one access key and one region. It
//! checks every request's SigV4 signature with its own code, so a request
//! made with another store's settings is refused (403) and recorded. Used by
//! the tests of `backup restore --from-env`, here and as a binary
//! (`tests/backup_from_env.rs`, `tests/actor_restore_large.rs`).
#![allow(unreachable_pub, dead_code)] // each of three test crates uses part of it

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use futures_util::TryStreamExt as _;
use object_store::{
    GetOptions, ObjectStore, ObjectStoreExt as _, PutMode, PutOptions, UpdateVersion,
    path::Path as Key,
};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

#[derive(Default)]
struct Log {
    /// `METHOD key` of every request it took.
    taken: Vec<String>,
    /// The same, of every request it refused for its credentials.
    refused: Vec<String>,
    /// PUTs under this key prefix are refused, those of a part apart.
    fail_puts: Option<String>,
    read_only: Option<String>,
    fail_upload: Option<FailUpload>,
    /// Multipart uploads neither completed nor aborted: their key and parts.
    uploads: BTreeMap<String, (String, BTreeMap<u32, Vec<u8>>)>,
    next_upload: u32,
    /// More requests at once than this are told to slow down.
    most: Option<usize>,
    now: usize,
    /// The next deletion is answered 503.
    slow_delete: bool,
    /// The next write or deletion of this key is done, and answered 500.
    lost: Option<String>,
    ages: HashMap<String, i64>,
    /// The next PUT under this prefix takes 3 s.
    slow_put: Option<String>,
    /// Every PUT under this prefix waits to be let go.
    hold: Option<String>,
    matching: Option<fn(&[u8]) -> bool>,
    /// The same, but each has landed: its answer waits.
    hold_answers: Option<String>,
    hold_suffix: Option<String>,
    /// How many wait, and how many times those that did were let go.
    held: usize,
    let_go: u64,
    /// The next listing that begins before this prefix ends with it, and says that there
    /// is more: once.
    page: Option<String>,
    /// That page was sent, and what follows waits.
    page_sent: bool,
}

impl Log {
    fn read_only(&self, key: &str) -> bool {
        self.read_only
            .as_ref()
            .is_some_and(|prefix| key.starts_with(prefix))
    }
}

/// Where a multipart upload fails.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FailUpload {
    /// Its second part is refused.
    Part,
    /// It is completed, and answered with an error.
    Completed,
}

pub struct S3 {
    pub bucket: &'static str,
    key_id: String,
    secret: String,
    region: &'static str,
    addr: SocketAddr,
    /// The same bucket for a client that hears late of a deploy ([`Self::hold_version`]).
    late: SocketAddr,
    /// What that client reads of an app's version, while it is held.
    version: Mutex<Option<Arc<dyn ObjectStore>>>,
    /// What the bucket holds, without the server.
    pub store: Arc<dyn ObjectStore>,
    log: Mutex<Log>,
    prune_account: std::sync::OnceLock<(String, String)>,
    said: std::sync::OnceLock<fn(&str) -> Option<String>>,
}

type Reply = (&'static str, String, Vec<u8>);

impl S3 {
    /// Serves `bucket` in `region` on the current runtime.
    pub async fn start(bucket: &'static str, region: &'static str) -> Arc<Self> {
        let key_id = format!("AK{}", bucket.to_ascii_uppercase());
        Self::start_with(bucket, region, key_id, format!("test-secret-of-{bucket}")).await
    }

    /// [`Self::start`] with these credentials.
    pub async fn start_with(
        bucket: &'static str,
        region: &'static str,
        key_id: String,
        secret: String,
    ) -> Arc<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let late = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = Arc::new(Self {
            bucket,
            key_id,
            secret,
            region,
            addr: listener.local_addr().unwrap(),
            late: late.local_addr().unwrap(),
            version: Mutex::default(),
            store: Arc::new(object_store::memory::InMemory::new()),
            log: Mutex::default(),
            prune_account: Default::default(),
            said: std::sync::OnceLock::new(),
        });
        for (listener, late) in [(listener, false), (late, true)] {
            let serving = Arc::clone(&server);
            tokio::spawn(async move {
                while let Ok((sock, _)) = listener.accept().await {
                    tokio::spawn(Arc::clone(&serving).handle(sock, late));
                }
            });
        }
        server
    }

    /// [`Self::settings`] of a client that [`Self::hold_version`] holds.
    pub fn late_settings(&self) -> Vec<(String, String)> {
        let mut settings = self.settings();
        let at = settings.iter_mut().find(|(k, _)| k == "AWS_ENDPOINT");
        at.unwrap().1 = format!("http://{}", self.late);
        settings
    }

    /// From now on a late client reads the version of `app` (its folder) that is there
    /// now, and nothing of a deploy after it. `None`: it reads what is there.
    pub async fn hold_version(&self, app: Option<&str>) {
        let Some(app) = app else {
            *self.version.lock().unwrap() = None;
            return;
        };
        let kept = object_store::memory::InMemory::new();
        // The version, and what says that there is news.
        for name in ["current", "changed"] {
            let key = Key::parse(format!("{app}/{name}")).unwrap();
            let bytes = self.store.get(&key).await.unwrap().bytes().await.unwrap();
            kept.put(&key, bytes.into()).await.unwrap();
        }
        *self.version.lock().unwrap() = Some(Arc::new(kept));
    }

    /// Where a client reads `key`.
    async fn store_of(&self, key: &str, late: bool) -> Arc<dyn ObjectStore> {
        let held = self.version.lock().unwrap().clone();
        match held.filter(|_| late && !key.is_empty()) {
            Some(held) if held.head(&Key::parse(key).unwrap()).await.is_ok() => held,
            _ => Arc::clone(&self.store),
        }
    }

    /// The `AWS_*` settings that open this bucket.
    pub fn settings(&self) -> Vec<(String, String)> {
        [
            ("AWS_ACCESS_KEY_ID", self.key_id.clone()),
            ("AWS_SECRET_ACCESS_KEY", self.secret.clone()),
            ("AWS_REGION", self.region.to_owned()),
            ("AWS_ENDPOINT", format!("http://{}", self.addr)),
            ("AWS_ALLOW_HTTP", "true".to_owned()),
        ]
        .map(|(name, value)| (name.to_owned(), value))
        .to_vec()
    }

    /// [`Self::settings`] as a settings file.
    pub fn env_file(&self) -> String {
        self.settings()
            .iter()
            .map(|(name, value)| format!("{name}={value}\n"))
            .collect()
    }

    /// Answers a GET of a key by this, where it gives something.
    pub fn say(&self, what: fn(&str) -> Option<String>) {
        let _ = self.said.set(what);
    }

    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    pub fn taken(&self) -> Vec<String> {
        self.log.lock().unwrap().taken.clone()
    }

    pub fn refused(&self) -> Vec<String> {
        self.log.lock().unwrap().refused.clone()
    }

    /// Deny writes under this prefix. An empty prefix covers the whole bucket.
    pub fn read_only(&self, prefix: &str) {
        self.log.lock().unwrap().read_only = Some(prefix.to_owned());
    }

    pub fn fail_puts(&self, prefix: Option<&str>) {
        self.log.lock().unwrap().fail_puts = prefix.map(str::to_owned);
    }

    /// Answers 503 `SlowDown` to every request past `most` at once, and
    /// takes 20 ms for each of the others.
    pub fn throttle(&self, most: usize) {
        self.log.lock().unwrap().most = Some(most);
    }

    /// Answers 503 to the next deletion, once.
    pub fn slow_next_delete(&self) {
        self.log.lock().unwrap().slow_delete = true;
    }

    /// Does the next write or deletion of `key`, and answers 500, once.
    pub fn lose_next_answer(&self, key: &str) {
        self.log.lock().unwrap().lost = Some(key.to_owned());
    }

    /// The next listing over the keys under `prefix`, and more, ends its first page with
    /// them. Its second page waits for [`Self::next_page`].
    pub fn page_after(&self, prefix: &str) {
        self.log.lock().unwrap().page = Some(prefix.to_owned());
    }
    pub async fn first_page_sent(&self) {
        while !self.log.lock().unwrap().page_sent {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
    pub fn next_page(&self) {
        self.log.lock().unwrap().page_sent = false;
    }

    /// Takes 3 s, then answers, for the next PUT under `prefix`, once.
    pub fn stall_next_put(&self, prefix: &str) {
        self.log.lock().unwrap().slow_put = Some(prefix.to_owned());
    }

    /// Lets every PUT under `prefix` land from now on, and holds its answer
    /// ([`Self::held`]), until `None`.
    pub fn hold_answers(&self, prefix: Option<&str>) {
        let mut log = self.log.lock().unwrap();
        log.hold_answers = prefix.map(str::to_owned);
        log.held = 0;
    }
    /// Hold an answer after a write to a run whose ID is not known in advance.
    pub fn hold_suffix(&self, suffix: Option<&str>) {
        let mut log = self.log.lock().unwrap();
        log.hold_suffix = suffix.map(str::to_owned);
        log.held = 0;
    }
    /// Holds every PUT under `prefix` from now on: [`Self::held`],
    /// [`Self::let_go`]. `None`: no longer, and those that wait are refused.
    pub fn hold_puts(&self, prefix: Option<&str>) {
        let mut log = self.log.lock().unwrap();
        log.hold = prefix.map(str::to_owned);
        log.matching = None;
        log.held = 0;
    }

    /// Only hold PUTs whose bodies match, leaving earlier steps of a command alone.
    pub fn hold_matching(&self, prefix: &str, matches: fn(&[u8]) -> bool) {
        let mut log = self.log.lock().unwrap();
        log.hold = Some(prefix.into());
        log.matching = Some(matches);
        log.held = 0;
    }

    /// Let current and future PUTs through in one step.
    pub fn release_puts(&self) {
        let mut log = self.log.lock().unwrap();
        log.hold = None;
        log.matching = None;
        log.held = 0;
        log.let_go += 1;
    }

    /// How many PUTs wait.
    pub fn held(&self) -> usize {
        self.log.lock().unwrap().held
    }

    /// Lets the PUTs that wait go on.
    pub fn let_go(&self) {
        let mut log = self.log.lock().unwrap();
        log.held = 0;
        log.let_go += 1;
    }

    pub fn fail_upload(&self, fail: Option<FailUpload>) {
        self.log.lock().unwrap().fail_upload = fail;
    }

    /// The keys of the multipart uploads still open.
    pub fn open_uploads(&self) -> Vec<String> {
        let log = self.log.lock().unwrap();
        log.uploads.values().map(|(key, _)| key.clone()).collect()
    }

    /// Every key the bucket holds.
    pub async fn keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self
            .store
            .list(None)
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
            .unwrap();
        keys.sort();
        keys
    }

    async fn handle(self: Arc<Self>, mut sock: tokio::net::TcpStream, late: bool) {
        let mut buf = Vec::new();
        let mut chunk = vec![0u8; 64 << 10];
        let head_end = loop {
            let n = sock.read(&mut chunk).await.unwrap_or(0);
            if n == 0 {
                return;
            }
            buf.extend_from_slice(&chunk[..n]);
            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
        let mut lines = head.split("\r\n");
        let mut first = lines.next().unwrap().split(' ');
        let method = first.next().unwrap().to_owned();
        let target = first.next().unwrap().to_owned();
        let headers: HashMap<String, String> = lines
            .filter_map(|l| l.split_once(':'))
            .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_owned()))
            .collect();
        let length: usize = headers
            .get("content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let mut body = buf[head_end..].to_vec();
        while body.len() < length {
            let n = sock.read(&mut chunk).await.unwrap_or(0);
            if n == 0 {
                return;
            }
            body.extend_from_slice(&chunk[..n]);
        }
        let (path, query) = target.split_once('?').unwrap_or((&target, ""));
        let key = decode(path)
            .strip_prefix(&format!("/{}", self.bucket))
            .map(|key| key.trim_start_matches('/').to_owned());
        let what = format!("{method} {}", key.as_deref().unwrap_or(path));
        let signed = self.signed(&method, path, query, &headers);
        let failing = {
            let mut log = self.log.lock().unwrap();
            if signed && key.is_some() {
                log.taken.push(what);
            } else {
                log.refused.push(what);
            }
            key.as_deref().is_some_and(|key| {
                (!matches!(method.as_str(), "GET" | "HEAD") && log.read_only(key))
                    || (method == "PUT"
                        && !query.contains("uploadId=")
                        && log
                            .fail_puts
                            .as_ref()
                            .is_some_and(|prefix| key.starts_with(prefix)))
            })
        };
        let most = {
            let mut log = self.log.lock().unwrap();
            log.now += 1;
            if query.starts_with("delete") && std::mem::take(&mut log.slow_delete) {
                Some(true)
            } else {
                log.most.map(|most| log.now > most)
            }
        };
        let stalled = {
            let mut log = self.log.lock().unwrap();
            let slow = |prefix: &String| key.as_ref().is_some_and(|k| k.starts_with(prefix));
            method == "PUT" && log.slow_put.take_if(|prefix| slow(prefix)).is_some()
        };
        if stalled {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        }
        let failing =
            failing || method == "PUT" && self.refused_after_a_wait(key.as_deref(), &body).await;
        if most == Some(false) {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let landing = key.clone();
        let named = format!("<Key>{}</Key>", self.lost_key().unwrap_or_default());
        let lost = method != "GET" && self.lost_key() == key
            || query.starts_with("delete") && String::from_utf8_lossy(&body).contains(&named);
        let (status, extra, reply) = match key {
            _ if most == Some(true) => error("503 Slow Down", "SlowDown"),
            Some(key) if signed && !failing => {
                let store = self.store_of(&key, late).await;
                self.answer(&store, &method, &key, query, &headers, body)
                    .await
            }
            _ => error("403 Forbidden", "AccessDenied"),
        };
        let (status, extra, reply) = if lost {
            self.log.lock().unwrap().lost = None;
            error("500 Internal Server Error", "InternalError")
        } else {
            (status, extra, reply)
        };
        self.log.lock().unwrap().now -= 1;
        self.landed_and_waits(&method, landing.as_deref()).await;
        // A HEAD's length is its object's; it has no body.
        let mut out = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n{extra}\r\n",
            reply.len()
        )
        .into_bytes();
        if method != "HEAD" {
            out.extend_from_slice(&reply);
        }
        let _ = sock.write_all(&out).await;
    }

    fn lost_key(&self) -> Option<String> {
        self.log.lock().unwrap().lost.clone()
    }

    /// Waits while the answer to a PUT of `key` is held.
    async fn landed_and_waits(&self, method: &str, key: Option<&str>) {
        let names = |log: &Log| {
            let hold = log.hold_answers.as_ref().zip(key);
            method == "PUT"
                && (hold.is_some_and(|(prefix, key)| key.starts_with(prefix))
                    || log
                        .hold_suffix
                        .as_ref()
                        .zip(key)
                        .is_some_and(|(suffix, key)| key.ends_with(suffix)))
        };
        {
            let mut log = self.log.lock().unwrap();
            if !names(&log) {
                return;
            }
            log.held += 1;
        }
        while names(&self.log.lock().unwrap()) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    /// Waits while a PUT of `key` is held. Whether it is refused then.
    async fn refused_after_a_wait(&self, key: Option<&str>, body: &[u8]) -> bool {
        let names = |log: &Log| {
            let hold = log.hold.as_ref().zip(key);
            hold.is_some_and(|(prefix, key)| key.starts_with(prefix))
        };
        let turn = {
            let mut log = self.log.lock().unwrap();
            if !names(&log) || log.matching.is_some_and(|matches| !matches(body)) {
                return false;
            }
            log.held += 1;
            log.let_go
        };
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            let log = self.log.lock().unwrap();
            if log.let_go != turn {
                return false;
            }
            if !names(&log) {
                return true;
            }
        }
    }

    async fn answer(
        &self,
        store: &Arc<dyn ObjectStore>,
        method: &str,
        key: &str,
        query: &str,
        headers: &HashMap<String, String>,
        body: Vec<u8>,
    ) -> Reply {
        // The store's own ETags are quoted, as the header's are.
        let tag = |name: &str| headers.get(name).cloned();
        if query.contains("uploadId=") || query == "uploads" || query == "uploads=" {
            return self.multipart(method, key, query, body).await;
        }
        if let Some(said) = self.said.get().and_then(|say| say(key)) {
            let extra = "ETag: \"said\"\r\nLast-Modified: Sat, 26 Dec 2026 00:00:00 GMT\r\n";
            return ("200 OK", extra.to_owned(), said.into_bytes());
        }
        match method {
            "GET" if key.is_empty() => self.list(query).await,
            "GET" | "HEAD" => {
                let options = GetOptions {
                    if_match: tag("if-match"),
                    ..Default::default()
                };
                match store.get_opts(&Key::parse(key).unwrap(), options).await {
                    Ok(got) => {
                        let extra = format!(
                            "ETag: {}\r\nLast-Modified: {}\r\n",
                            got.meta.e_tag.clone().unwrap(),
                            got.meta.last_modified.format("%a, %d %b %Y %H:%M:%S GMT")
                        );
                        let body = got.bytes().await.unwrap().to_vec();
                        // `bytes=FIRST-LAST`, the one form a client here sends.
                        let range = headers.get("range").and_then(|range| {
                            let (from, to) = range.strip_prefix("bytes=")?.split_once('-')?;
                            Some((from.parse::<usize>().ok()?, to.parse::<usize>().ok()?))
                        });
                        let Some((from, to)) = range else {
                            return ("200 OK", extra, body);
                        };
                        let to = to.min(body.len() - 1);
                        let extra =
                            format!("{extra}Content-Range: bytes {from}-{to}/{}\r\n", body.len());
                        ("206 Partial Content", extra, body[from..=to].to_vec())
                    }
                    Err(object_store::Error::Precondition { .. }) => {
                        error("412 Precondition Failed", "PreconditionFailed")
                    }
                    Err(_) => error("404 Not Found", "NoSuchKey"),
                }
            }
            // A copy inside the bucket, of a version that a deploy keeps.
            "PUT" if headers.contains_key("x-amz-copy-source") => {
                let from = decode(headers["x-amz-copy-source"].trim_start_matches('/'));
                let from = from.strip_prefix(&format!("{}/", self.bucket)).unwrap();
                let (from, to) = (Key::parse(from).unwrap(), Key::parse(key).unwrap());
                if self.store.copy(&from, &to).await.is_err() {
                    return error("404 Not Found", "NoSuchKey");
                }
                let meta = self.store.head(&to).await.unwrap();
                let body = format!(
                    "<CopyObjectResult><LastModified>{}</LastModified><ETag>{}</ETag></CopyObjectResult>",
                    meta.last_modified.to_rfc3339(),
                    meta.e_tag.unwrap()
                );
                ("200 OK", String::new(), body.into_bytes())
            }
            "PUT" => {
                let mode = if headers.contains_key("if-none-match") {
                    PutMode::Create
                } else if let Some(e_tag) = tag("if-match") {
                    PutMode::Update(UpdateVersion {
                        e_tag: Some(e_tag),
                        version: None,
                    })
                } else {
                    PutMode::Overwrite
                };
                let options = PutOptions {
                    mode,
                    ..Default::default()
                };
                match self
                    .store
                    .put_opts(&Key::parse(key).unwrap(), body.into(), options)
                    .await
                {
                    Ok(put) => (
                        "200 OK",
                        format!("ETag: {}\r\n", put.e_tag.unwrap()),
                        Vec::new(),
                    ),
                    Err(_) => error("412 Precondition Failed", "PreconditionFailed"),
                }
            }
            "POST" if key.is_empty() && query.starts_with("delete") => {
                self.delete_objects(&String::from_utf8(body).unwrap()).await
            }
            _ => error("400 Bad Request", "NotImplemented"),
        }
    }

    /// Create, `UploadPart`, complete and abort of a multipart upload.
    async fn multipart(&self, method: &str, key: &str, query: &str, body: Vec<u8>) -> Reply {
        let id = parameter(query, "uploadId");
        let (whole, fail) = {
            let mut log = self.log.lock().unwrap();
            let fail = log.fail_upload;
            match (method, id) {
                ("POST", None) => {
                    log.next_upload += 1;
                    let id = format!("upload-{}", log.next_upload);
                    log.uploads
                        .insert(id.clone(), (key.to_owned(), BTreeMap::new()));
                    let result = format!(
                        "<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
                    );
                    return ("200 OK", String::new(), result.into_bytes());
                }
                ("PUT", Some(id)) => {
                    let part: u32 = parameter(query, "partNumber").unwrap().parse().unwrap();
                    if part == 2 && fail == Some(FailUpload::Part) {
                        return error("403 Forbidden", "AccessDenied");
                    }
                    let Some((_, parts)) = log.uploads.get_mut(&id) else {
                        return error("404 Not Found", "NoSuchUpload");
                    };
                    parts.insert(part, body);
                    return ("200 OK", format!("ETag: \"part-{part}\"\r\n"), Vec::new());
                }
                ("DELETE", Some(id)) => {
                    log.uploads.remove(&id);
                    return ("204 No Content", String::new(), Vec::new());
                }
                (_, Some(id)) => match log.uploads.remove(&id) {
                    Some((_, parts)) => (parts.into_values().flatten().collect::<Vec<u8>>(), fail),
                    None => return error("404 Not Found", "NoSuchUpload"),
                },
                _ => return error("400 Bad Request", "NotImplemented"),
            }
        };
        let put = self
            .store
            .put(&Key::parse(key).unwrap(), whole.into())
            .await;
        if fail == Some(FailUpload::Completed) {
            return error("403 Forbidden", "AccessDenied");
        }
        // The client reads the tag from the body, quoted.
        let result = format!(
            "<CompleteMultipartUploadResult><ETag>{}</ETag></CompleteMultipartUploadResult>",
            put.unwrap().e_tag.unwrap().replace('"', "&quot;")
        );
        ("200 OK", String::new(), result.into_bytes())
    }

    async fn list(&self, query: &str) -> Reply {
        let prefix = parameter(query, "prefix").unwrap_or_default();
        let mut after = parameter(query, "start-after").unwrap_or_default();
        let mut end = None;
        if let Some(token) = parameter(query, "continuation-token") {
            while self.log.lock().unwrap().page_sent {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            after = token;
        } else {
            let mut log = self.log.lock().unwrap();
            let ends = |p: &mut String| p.starts_with(&prefix) && *p != prefix && after < *p;
            if let Some(page) = log.page.take_if(ends) {
                log.page_sent = true;
                // Behind every key under it.
                end = Some(format!("{}0", page.trim_end_matches('/')));
            }
        }
        let folders = parameter(query, "delimiter").is_some();
        let mut common = BTreeSet::new();
        let mut listed: Vec<_> = self.store.list(None).try_collect().await.unwrap();
        listed.sort_by(|a, b| a.location.cmp(&b.location));
        let contents: String = listed
            .into_iter()
            .filter(|meta| {
                let key = meta.location.as_ref();
                let Some(tail) = key.strip_prefix(&prefix).filter(|_| key > after.as_str()) else {
                    return false;
                };
                if end.as_ref().is_some_and(|end| key > end.as_str()) {
                    return false;
                }
                match tail.split_once('/') {
                    Some((folder, _)) if folders => {
                        common.insert(format!("{prefix}{folder}/"));
                        false
                    }
                    _ => true,
                }
            })
            .map(|mut meta| {
                if let Some(days) = self.log.lock().unwrap().ages.get(meta.location.as_ref()) {
                    meta.last_modified -= chrono::Duration::days(*days);
                }
                format!(
                    "<Contents><Key>{}</Key><Size>{}</Size><LastModified>{}</LastModified><ETag>{}</ETag></Contents>",
                    meta.location,
                    meta.size,
                    meta.last_modified.format("%Y-%m-%dT%H:%M:%S%.3fZ"),
                    meta.e_tag.unwrap().replace('"', "&quot;")
                )
            })
            .collect();
        let common: String = common
            .into_iter()
            .map(|p| format!("<CommonPrefixes><Prefix>{p}</Prefix></CommonPrefixes>"))
            .collect();
        let more = end.map(|end| {
            format!("<IsTruncated>true</IsTruncated><NextContinuationToken>{end}</NextContinuationToken>")
        });
        let more = more.unwrap_or_default();
        let list = format!("<ListBucketResult>{contents}{common}{more}</ListBucketResult>");
        ("200 OK", String::new(), list.into_bytes())
    }

    async fn delete_objects(&self, body: &str) -> Reply {
        let mut deleted = String::new();
        for part in body.split("<Key>").skip(1) {
            let key = part.split("</Key>").next().unwrap();
            {
                let mut log = self.log.lock().unwrap();
                log.taken.push(format!("DELETE {key}"));
                if log.read_only(key) {
                    return error("403 Forbidden", "AccessDenied");
                }
            }
            let _ = self.store.delete(&Key::parse(key).unwrap()).await;
            deleted.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
        }
        let result = format!("<DeleteResult>{deleted}</DeleteResult>");
        ("200 OK", String::new(), result.into_bytes())
    }

    /// Make a key look this many days older in a listing.
    pub fn age(&self, key: String, days: i64) {
        self.log.lock().unwrap().ages.insert(key, days);
    }

    pub fn prune_account(&self, id: &str, secret: &str) {
        self.prune_account
            .set((id.to_owned(), secret.to_owned()))
            .unwrap();
    }

    /// Whether the request carries this bucket's own SigV4 signature.
    fn signed(
        &self,
        method: &str,
        path: &str,
        query: &str,
        headers: &HashMap<String, String>,
    ) -> bool {
        let field = |name: &str| {
            headers
                .get("authorization")
                .and_then(|auth| auth.split_once(&format!("{name}=")))
                .map(|(_, rest)| rest.split(',').next().unwrap().trim().to_owned())
                .unwrap_or_default()
        };
        let date = headers.get("x-amz-date").cloned().unwrap_or_default();
        let Some(day) = date.get(..8) else {
            return false;
        };
        let scope = format!("{day}/{}/s3/aws4_request", self.region);
        let (id, secret) = match self.prune_account.get() {
            Some((id, secret))
                if path.contains("/prunes/")
                    || path.contains("/prune-done/")
                    || method == "DELETE"
                    || query.starts_with("delete")
                    || field("Credential") == format!("{id}/{scope}") =>
            {
                (id, secret)
            }
            _ => (&self.key_id, &self.secret),
        };
        if field("Credential") != format!("{id}/{scope}") {
            return false;
        }
        let names = field("SignedHeaders");
        let signed_headers: String = names
            .split(';')
            .map(|name| format!("{name}:{}\n", headers.get(name).map_or("", String::as_str)))
            .collect();
        let mut parameters: Vec<String> = query
            .split('&')
            .filter(|p| !p.is_empty())
            .map(|p| {
                let (k, v) = p.split_once('=').unwrap_or((p, ""));
                format!("{}={}", encode(&decode(k)), encode(&decode(v)))
            })
            .collect();
        parameters.sort();
        let canonical = format!(
            "{method}\n{path}\n{}\n{signed_headers}\n{names}\n{}",
            parameters.join("&"),
            headers
                .get("x-amz-content-sha256")
                .map_or("", String::as_str)
        );
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{date}\n{scope}\n{:x}",
            Sha256::digest(canonical.as_bytes())
        );
        let key = [day, self.region, "s3", "aws4_request"]
            .iter()
            .fold(format!("AWS4{secret}").into_bytes(), |key, part| {
                hmac(&key, part.as_bytes())
            });
        let expected: String = hmac(&key, to_sign.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        field("Signature") == expected
    }
}

fn parameter(query: &str, name: &str) -> Option<String> {
    query
        .split('&')
        .filter_map(|p| p.split_once('='))
        .find(|(k, _)| *k == name)
        .map(|(_, v)| decode(v))
}

fn error(status: &'static str, code: &str) -> Reply {
    let body = format!("<Error><Code>{code}</Code><Message>{code}</Message></Error>");
    (status, String::new(), body.into_bytes())
}

fn hmac(key: &[u8], message: &[u8]) -> Vec<u8> {
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key);
    ring::hmac::sign(&key, message).as_ref().to_vec()
}

fn decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            out.push(u8::from_str_radix(&text[i + 1..i + 3], 16).unwrap());
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap()
}

fn encode(text: &str) -> String {
    text.bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
                char::from(b).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}
