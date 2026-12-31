use super::*;
use http_body_util::BodyExt;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

async fn fixture(mode: &str) -> (tempfile::TempDir, State) {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut index = Index {
        not_found: mode.into(),
        ..Index::default()
    };
    index.immutable.insert("assets/".into());
    index.front_first.insert("api/".into());
    for name in [
        "index.html",
        "404.html",
        "assets/a.js",
        "dir/index.html",
        "api/a",
    ] {
        let mut contents = Vec::new();
        for bytes in [b"plain content".as_slice(), b"brotli", b"gzip"] {
            let hash = digest(bytes);
            store
                .put(
                    &format!("apps/t/a/_assets/content/{hash}").into(),
                    PutPayload::from(bytes.to_vec()),
                )
                .await
                .unwrap();
            contents.push(Content {
                digest: hash,
                size: bytes.len() as u64,
            });
        }
        index.files.insert(
            name.into(),
            File {
                content_type: "text/html;charset=utf-8".into(),
                identity: contents[0].clone(),
                br: Some(contents[1].clone()),
                gzip: Some(contents[2].clone()),
            },
        );
    }
    let state = State::new(
        Some(Deployed {
            index: Arc::new(index),
            previous: None,
            app: crate::apps::AppRef::new(store, "", "t", "a"),
        }),
        dir.path().join("assets/t/a"),
        Cache::new(1024),
        crate::metrics::app_labels("t", "a"),
    );
    (dir, state)
}
async fn response(
    state: &State,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> Response<HyperOutgoingBody> {
    let mut req = Request::builder().method(method).uri(path);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    state
        .answer(&req.body(()).unwrap())
        .await
        .expect("asset response")
}
#[tokio::test]
async fn assets_responses_status_headers_and_encodings() {
    let (_dir, state) = fixture("front").await;
    let plain_tag = format!("\"{}\"", &digest(b"plain content")[..32]);
    let br_tag = format!("\"{}\"", &digest(b"brotli")[..32]);
    for (headers, status, body, encoding) in [
        (vec![], 200, b"plain content".as_slice(), None),
        (
            vec![("accept-encoding", "gzip, br")],
            200,
            b"brotli".as_slice(),
            Some("br"),
        ),
        (
            vec![("accept-encoding", "br;q=0, gzip")],
            200,
            b"gzip".as_slice(),
            Some("gzip"),
        ),
        (vec![("if-none-match", "*")], 304, b"".as_slice(), None),
        (
            vec![("range", "bytes=0-4"), ("accept-encoding", "br")],
            206,
            b"plain".as_slice(),
            None,
        ),
        (vec![("range", "bytes=999-")], 416, b"".as_slice(), None),
        (
            vec![
                ("range", "bytes=0-4"),
                ("if-range", br_tag.as_str()),
                ("accept-encoding", "br"),
            ],
            200,
            b"brotli".as_slice(),
            Some("br"),
        ),
    ] {
        let res = response(&state, "GET", "/assets/a.js", &headers).await;
        assert_eq!(res.status().as_u16(), status);
        assert_eq!(
            res.headers()
                .get("content-encoding")
                .map(|v| v.to_str().unwrap()),
            encoding
        );
        assert_eq!(res.headers()["vary"], "Accept-Encoding");
        assert_eq!(
            res.headers()["cache-control"],
            "public, max-age=31536000, immutable"
        );
        if status == 206 {
            assert_eq!(res.headers()["content-range"], "bytes 0-4/13");
            assert_eq!(res.headers()["etag"], plain_tag);
        }
        if status == 416 {
            assert_eq!(res.headers()["content-range"], "bytes */13");
        }
        assert_eq!(res.into_body().collect().await.unwrap().to_bytes(), body);
    }
    let weak = format!("\"other\", W/{plain_tag}");
    assert_eq!(
        response(&state, "GET", "/index.html", &[("if-none-match", &weak)])
            .await
            .status(),
        304
    );
    let head = response(&state, "HEAD", "/index.html", &[]).await;
    assert_eq!(head.status(), 200);
    assert_eq!(head.headers()["content-length"], "13");
    assert!(
        head.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );
    let redirect = response(&state, "GET", "/dir?x=1", &[]).await;
    assert_eq!(redirect.status(), 308);
    assert_eq!(redirect.headers()["location"], "/dir/?x=1");
    for path in ["/%61ctor/a", "/%5fwasmkeep/health"] {
        assert_eq!(response(&state, "GET", path, &[]).await.status(), 400);
    }
}
#[tokio::test]
async fn assets_not_found_and_front_first() {
    for mode in ["front", "spa", "404"] {
        let (_dir, state) = fixture(mode).await;
        for path in ["/api/a", "/bad%2fpath", "/../x"] {
            assert!(
                state
                    .answer(&Request::get(path).body(()).unwrap())
                    .await
                    .is_none()
            );
        }
        let req = Request::get("/missing.js").body(()).unwrap();
        if mode == "404" {
            let res = state.answer(&req).await.unwrap();
            assert_eq!(res.status(), 404);
            assert_eq!(res.headers()["cache-control"], "no-store");
        } else {
            assert!(state.answer(&req).await.is_none());
        }
        if mode == "spa" {
            let res = response(&state, "GET", "/route", &[("accept", "text/html")]).await;
            assert_eq!(res.status(), 200);
            assert_eq!(res.headers()["cache-control"], "no-cache");
            assert!(
                res.headers()["vary"]
                    .to_str()
                    .unwrap()
                    .contains("Sec-Fetch-Mode")
            );
        }
        assert!(
            state
                .answer(&Request::post("/index.html").body(()).unwrap())
                .await
                .is_none()
        );
    }
}

#[tokio::test]
async fn assets_cache_global_lru_integrity_and_restart() {
    let (dir, mut state) = fixture("front").await;
    state.cache = Cache::new(18);
    let body = response(&state, "GET", "/index.html", &[])
        .await
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(body, b"plain content".as_slice());
    response(&state, "GET", "/index.html", &[("accept-encoding", "br")])
        .await
        .into_body()
        .collect()
        .await
        .unwrap();
    {
        let entries = state.cache.inner.lock().unwrap();
        assert_eq!(entries.bytes, 6);
        assert_eq!(entries.files.len(), 1);
    }
    assert!(!state.dir.join(digest(b"plain content")).exists());
    // A sibling app cannot use the first app's cached digest, even within the same process budget.
    let mut other = state.clone();
    other.dir = dir.path().join("assets/t/other");
    other.current.as_mut().unwrap().app = crate::apps::AppRef::new(
        Arc::new(object_store::memory::InMemory::new()),
        "",
        "t",
        "other",
    );
    assert_eq!(
        response(&other, "GET", "/index.html", &[("accept-encoding", "br")])
            .await
            .status(),
        503
    );
    // Startup rejects altered bytes and enforces the byte limit on retained files.
    std::fs::write(state.dir.join(digest(b"brotli")), b"badbad").unwrap();
    let restarted = State::new(
        state.current.clone(),
        state.dir.clone(),
        Cache::new(4),
        state.labels.clone(),
    );
    restarted.initialize().unwrap();
    assert!(!state.dir.join(digest(b"brotli")).exists());
    assert_eq!(restarted.cache.inner.lock().unwrap().bytes, 0);
    // Files larger than the retained cache budget stream from the bucket, never kept.
    let res = response(&restarted, "GET", "/index.html", &[]).await;
    assert_eq!(
        res.into_body().collect().await.unwrap().to_bytes(),
        b"plain content".as_slice()
    );
    assert_eq!(restarted.cache.inner.lock().unwrap().bytes, 0);
    // Correct-sized tampering in the bucket cannot be served.
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    store
        .put(
            &format!("apps/t/a/_assets/content/{}", digest(b"plain content")).into(),
            b"wrong content".to_vec().into(),
        )
        .await
        .unwrap();
    other.current.as_mut().unwrap().app = crate::apps::AppRef::new(store, "", "t", "a");
    let res = response(&other, "GET", "/index.html", &[]).await;
    assert_eq!(res.status(), 503);
    assert_eq!(res.headers()["retry-after"], "1");
}

#[tokio::test]
async fn assets_previous_index_survives_restart_and_rollback() {
    let (_dir, state) = fixture("front").await;
    state.persist().unwrap();
    let old = state.current.clone();
    let mut deployed = old.clone().unwrap();
    let mut index = (*deployed.index).clone();
    index
        .files
        .insert("assets/b.js".into(), index.files["assets/a.js"].clone());
    index.files.remove("assets/a.js");
    index.files.remove("index.html");
    deployed.index = Arc::new(index);
    let switched = state.switched(Some(deployed.clone())).unwrap();
    assert_eq!(
        response(&switched, "GET", "/assets/a.js", &[])
            .await
            .status(),
        200
    );
    assert!(
        switched
            .answer(&Request::get("/index.html").body(()).unwrap())
            .await
            .is_none()
    );
    let restarted = State::new(
        Some(deployed),
        state.dir.clone(),
        state.cache.clone(),
        state.labels.clone(),
    );
    assert_eq!(
        response(&restarted, "GET", "/assets/a.js", &[])
            .await
            .status(),
        200
    );
    let rollback = restarted.switched(old).unwrap();
    assert_eq!(
        response(&rollback, "GET", "/index.html", &[])
            .await
            .status(),
        200
    );
    assert_eq!(
        response(&rollback, "GET", "/assets/b.js", &[])
            .await
            .status(),
        200
    );
    assert!(
        !rollback
            .previous
            .as_ref()
            .unwrap()
            .files
            .contains_key("index.html")
    );
    let restarted = State::new(
        rollback.current.clone(),
        state.dir.clone(),
        state.cache.clone(),
        state.labels.clone(),
    );
    assert_eq!(
        response(&restarted, "GET", "/assets/b.js", &[])
            .await
            .status(),
        200
    );
}

#[tokio::test]
async fn assets_more_ranges_and_not_found_headers() {
    let (_dir, mut state) = fixture("404").await;
    for (range, expected, body) in [
        ("bytes=-7", 206, "content"),
        ("bytes=6-", 206, "content"),
        ("bytes=0-999", 206, "plain content"),
        ("bytes=0-1,4-5", 200, "plain content"),
        ("invalid", 200, "plain content"),
        ("bytes=-0", 416, ""),
    ] {
        let res = response(&state, "GET", "/index.html", &[("range", range)]).await;
        assert_eq!(res.status().as_u16(), expected);
        assert_eq!(
            res.into_body().collect().await.unwrap().to_bytes(),
            body.as_bytes()
        );
    }
    let res = response(&state, "HEAD", "/index.html", &[("range", "bytes=1-2")]).await;
    assert_eq!(res.status(), 206);
    assert_eq!(res.headers()["content-length"], "2");
    assert!(
        res.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );
    Arc::make_mut(&mut state.current.as_mut().unwrap().index)
        .files
        .remove("404.html");
    let res = response(&state, "HEAD", "/missing", &[]).await;
    assert_eq!(res.status(), 404);
    assert_eq!(res.headers()["cache-control"], "no-store");
    assert_eq!(res.headers()["content-length"], "10");
    assert!(
        res.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );
}

#[tokio::test]
async fn assets_cache_eviction_spans_app_directories_and_metrics_are_labeled() {
    let (_a, mut first) = fixture("front").await;
    let (_b, mut second) = fixture("front").await;
    let cache = Cache::new(8);
    first.cache = cache.clone();
    second.cache = cache.clone();
    first.labels = crate::metrics::app_labels("cache-test", "first");
    second.labels = crate::metrics::app_labels("cache-test", "second");
    response(&first, "GET", "/", &[("accept-encoding", "br")])
        .await
        .into_body()
        .collect()
        .await
        .unwrap();
    response(&second, "GET", "/", &[("accept-encoding", "gzip")])
        .await
        .into_body()
        .collect()
        .await
        .unwrap();
    assert_eq!(cache.inner.lock().unwrap().bytes, 4);
    assert!(!first.dir.join(digest(b"brotli")).exists());
    assert!(second.dir.join(digest(b"gzip")).exists());
    let page = crate::metrics::render(Default::default());
    for row in [
        "wasmkeep_asset_cache_bytes{tenant=\"cache-test\",app=\"first\"} 0",
        "wasmkeep_asset_cache_bytes{tenant=\"cache-test\",app=\"second\"} 4",
        "wasmkeep_asset_requests_total{tenant=\"cache-test\",app=\"first\",outcome=\"ok\"} 1",
        "wasmkeep_asset_bytes_total{tenant=\"cache-test\",app=\"second\",encoding=\"gzip\"} 4",
    ] {
        assert!(page.contains(row), "missing {row}");
    }
}

#[tokio::test]
async fn assets_encoding_conditionals_and_exclusions() {
    let (_dir, state) = fixture("front").await;
    let br_tag = format!("\"{}\"", &digest(b"brotli")[..32]);
    let weak = format!("W/{br_tag}");
    let res = response(
        &state,
        "GET",
        "/",
        &[("accept-encoding", "br"), ("if-none-match", &weak)],
    )
    .await;
    assert_eq!(res.status(), 304);
    assert_eq!(res.headers()["etag"], br_tag);
    for method in ["GET", "HEAD"] {
        let res = response(
            &state,
            method,
            "/",
            &[("accept-encoding", "br;q=0,gzip;q=0,identity;q=0")],
        )
        .await;
        assert_eq!(res.status(), 406);
        assert_eq!(res.headers()["vary"], "Accept-Encoding");
    }
    let res = response(
        &state,
        "GET",
        "/",
        &[
            ("range", "bytes=0-1"),
            ("if-range", "Wed, 21 Oct 2015 07:28:00 GMT"),
            ("accept-encoding", "gzip"),
        ],
    )
    .await;
    assert_eq!(res.status(), 200);
    assert_eq!(res.headers()["content-encoding"], "gzip");
    let res = response(
        &state,
        "GET",
        "/",
        &[
            ("range", "bytes=0-1"),
            ("accept-encoding", "identity;q=0,br"),
        ],
    )
    .await;
    assert_eq!(res.status(), 206);
    assert!(!res.headers().contains_key("content-encoding"));
}

#[tokio::test]
#[cfg(unix)]
async fn dev_assets_live_reads_headers_modes_and_symlink_replacement() {
    for mode in ["front", "spa", "404"] {
        let (dir, deployed) = fixture(mode).await;
        let mut index = (*deployed.current.as_ref().unwrap().index).clone();
        for (name, file) in &mut index.files {
            let path = dir.path().join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, b"plain content").unwrap();
            file.br = None;
            file.gzip = None;
        }
        let local = Local::new(dir.path(), index.clone()).unwrap();
        let state = State::new(None, dir.path().join("unused"), Cache::new(0), "".into())
            .with_local(Some(local.clone()));
        let r = response(&state, "GET", "/", &[("accept-encoding", "gzip, br")]).await;
        assert_eq!(r.status(), 200);
        assert!(!r.headers().contains_key("content-encoding"));
        let old_tag = r.headers()["etag"].clone();
        assert_eq!(
            r.into_body().collect().await.unwrap().to_bytes(),
            "plain content"
        );
        // Reads come from disk even before the next table rebuild.
        std::fs::write(dir.path().join("index.html"), b"fresh content").unwrap();
        let r = response(&state, "GET", "/", &[]).await;
        assert_ne!(r.headers()["etag"], old_tag);
        assert_eq!(
            r.into_body().collect().await.unwrap().to_bytes(),
            "fresh content"
        );
        index.files.get_mut("index.html").unwrap().identity.digest = digest(b"fresh content");
        local.replace(index);
        let r = response(&state, "HEAD", "/", &[]).await;
        assert_ne!(r.headers()["etag"], old_tag);
        assert_eq!(r.headers()["content-length"], "13");
        assert!(r.into_body().collect().await.unwrap().to_bytes().is_empty());
        let r = response(&state, "GET", "/", &[("range", "bytes=0-4")]).await;
        assert_eq!(r.status(), 206);
        assert_eq!(r.into_body().collect().await.unwrap().to_bytes(), "fresh");
        let req = Request::builder()
            .uri("/missing")
            .header("accept", "text/html")
            .body(())
            .unwrap();
        let r = state.answer(&req).await;
        match mode {
            "front" => assert!(r.is_none()),
            "spa" => {
                let r = r.unwrap();
                assert_eq!(r.status(), 200);
                assert_eq!(r.headers()["cache-control"], "no-cache");
                assert_eq!(
                    r.into_body().collect().await.unwrap().to_bytes(),
                    "fresh content"
                );
            }
            _ => {
                let r = r.unwrap();
                assert_eq!(r.status(), 404);
                assert_eq!(r.headers()["cache-control"], "no-store");
            }
        }
        assert!(
            state
                .answer(&Request::builder().uri("/api/a").body(()).unwrap())
                .await
                .is_none()
        );
        assert_eq!(
            response(&state, "GET", "/dir?q=1", &[]).await.headers()["location"],
            "/dir/?q=1"
        );
        assert_eq!(
            response(&state, "GET", "/assets/a.js", &[]).await.headers()["cache-control"],
            "public, max-age=31536000, immutable"
        );
        std::fs::remove_file(dir.path().join("index.html")).unwrap();
        std::os::unix::fs::symlink("/etc/passwd", dir.path().join("index.html")).unwrap();
        assert_eq!(response(&state, "GET", "/", &[]).await.status(), 503);
        std::fs::remove_dir_all(dir.path().join("dir")).unwrap();
        std::os::unix::fs::symlink("/etc", dir.path().join("dir")).unwrap();
        assert_eq!(response(&state, "GET", "/dir/", &[]).await.status(), 503);
        assert!(!dir.path().join("unused").exists());
    }
}

#[tokio::test]
async fn review_dev_edits_between_polls_have_current_length() {
    let dir = tempfile::tempdir().unwrap();
    let mut index = Index::default();
    index.files.insert(
        "index.html".into(),
        File {
            content_type: "text/plain".into(),
            identity: Content {
                digest: digest(b"old"),
                size: 3,
            },
            br: None,
            gzip: None,
        },
    );
    std::fs::write(dir.path().join("index.html"), b"old").unwrap();
    let local = Local::new(dir.path(), index).unwrap();
    let state = State::new(None, dir.path().join("unused"), Cache::new(0), "".into())
        .with_local(Some(local));
    for body in ["longer than the old file", "x"] {
        std::fs::write(dir.path().join("index.html"), body).unwrap();
        for method in ["GET", "HEAD"] {
            let r = response(&state, method, "/", &[]).await;
            assert_eq!(r.headers()["content-length"], body.len().to_string());
            assert_eq!(
                r.into_body().collect().await.unwrap().to_bytes(),
                if method == "HEAD" { "" } else { body }
            );
        }
        let r = response(&state, "GET", "/", &[("range", "bytes=0-99")]).await;
        assert_eq!(
            r.headers()["content-range"],
            format!("bytes 0-{}/{}", body.len() - 1, body.len())
        );
        assert_eq!(r.into_body().collect().await.unwrap().to_bytes(), body);
    }
}

/// A protected file is refused on the descriptor that is read: an indexed
/// asset replaced by a hard link to it between scans is not served.
#[cfg(unix)]
#[tokio::test]
async fn a_dev_asset_replaced_by_a_link_to_a_protected_file_is_not_served() {
    let dir = tempfile::tempdir().unwrap();
    let web = dir.path().join("web");
    std::fs::create_dir_all(&web).unwrap();
    let secret = dir.path().join("db.urls");
    std::fs::write(&secret, b"main=postgres://u:hunter2@h/d").unwrap();
    let mut index = Index::default();
    index.files.insert(
        "a.txt".into(),
        File {
            content_type: "text/plain".into(),
            identity: Content {
                digest: digest(b"plain"),
                size: 5,
            },
            br: None,
            gzip: None,
        },
    );
    std::fs::write(web.join("a.txt"), b"plain").unwrap();
    let local = Local::new(&web, index).unwrap();
    local.protect(&secret).unwrap();
    local.protect(&dir.path().join("missing.urls")).unwrap();
    assert_eq!(local.protected().len(), 1);
    let state = State::new(None, dir.path().join("unused"), Cache::new(0), "".into())
        .with_local(Some(local));
    let r = response(&state, "GET", "/a.txt", &[]).await;
    assert_eq!(r.status(), 200);
    std::fs::hard_link(&secret, web.join("swap")).unwrap();
    std::fs::rename(web.join("swap"), web.join("a.txt")).unwrap();
    let r = response(&state, "GET", "/a.txt", &[]).await;
    assert_ne!(r.status(), 200);
    let body = r.into_body().collect().await.unwrap().to_bytes();
    assert!(!String::from_utf8_lossy(&body).contains("hunter2"));
}

#[test]
fn review_register_hashes_without_shared_lock() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(digest(b"cached")), b"cached").unwrap();
    let mut cache = Cache::new(1024);
    Arc::get_mut(&mut cache).unwrap().before_hash = Some(|cache| {
        assert!(
            cache.inner.try_lock().is_ok(),
            "cache hashing holds shared serving lock"
        );
    });
    cache.register(dir.path(), &Arc::from("review")).unwrap();
    assert_eq!(cache.inner.lock().unwrap().bytes, 6);
}

#[derive(Debug)]
struct StalledStore {
    inner: object_store::memory::InMemory,
    started: tokio::sync::Notify,
    resume: tokio::sync::Notify,
    gets: std::sync::atomic::AtomicUsize,
}
impl std::fmt::Display for StalledStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "stalled store")
    }
}
#[async_trait::async_trait]
impl ObjectStore for StalledStore {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(p, b, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if !o.head
            && p.as_ref().contains("apps/t/a/")
            && p.filename() == Some(digest(b"plain content").as_str())
        {
            self.gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.started.notify_one();
            self.resume.notified().await;
        }
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        p: futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(p)
    }
    fn list(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(p)
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        a: &object_store::path::Path,
        b: &object_store::path::Path,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}
#[tokio::test]
async fn review_cold_get_does_not_block_other_paths_or_hits() {
    let (_dir, mut first) = fixture("front").await;
    let store = Arc::new(StalledStore {
        inner: Default::default(),
        started: Default::default(),
        resume: Default::default(),
        gets: Default::default(),
    });
    for app in ["a", "b"] {
        for bytes in [b"plain content".as_slice(), b"brotli", b"gzip"] {
            store
                .put(
                    &format!("apps/t/{app}/_assets/content/{}", digest(bytes)).into(),
                    bytes.to_vec().into(),
                )
                .await
                .unwrap();
        }
    }
    first.current.as_mut().unwrap().app = crate::apps::AppRef::new(store.clone(), "", "t", "a");
    let mut second = first.clone();
    second.dir = first.dir.with_file_name("b");
    second.current.as_mut().unwrap().app = crate::apps::AppRef::new(store.clone(), "", "t", "b");
    // Warm hits in each app before stalling a different representation/path.
    for state in [&first, &second] {
        assert_eq!(
            response(state, "GET", "/", &[("accept-encoding", "gzip")])
                .await
                .status(),
            200
        );
    }
    let cold_state = first.clone();
    let cold = tokio::spawn(async move { response(&cold_state, "GET", "/", &[]).await });
    tokio::time::timeout(std::time::Duration::from_secs(2), store.started.notified())
        .await
        .unwrap();
    let duplicate_state = first.clone();
    let duplicate = tokio::spawn(async move { response(&duplicate_state, "GET", "/", &[]).await });
    for state in [&first, &second] {
        for encoding in ["gzip", "br"] {
            let r = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                response(
                    state,
                    "GET",
                    "/assets/a.js",
                    &[("accept-encoding", encoding)],
                ),
            )
            .await
            .expect("unrelated hit/cold path blocked");
            assert_eq!(r.status(), 200);
            r.into_body().collect().await.unwrap();
        }
    }
    assert_eq!(response(&second, "GET", "/", &[]).await.status(), 200);
    store.resume.notify_one();
    assert_eq!(cold.await.unwrap().status(), 200);
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(2), duplicate)
            .await
            .unwrap()
            .unwrap()
            .status(),
        200
    );
    assert_eq!(store.gets.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// Holds every content GET of app `a` until a permit is added to `open`; with `split`,
/// answers in 4-byte chunks.
#[derive(Debug)]
struct GatedStore {
    inner: object_store::memory::InMemory,
    gets: std::sync::atomic::AtomicUsize,
    open: tokio::sync::Semaphore,
    split: std::sync::atomic::AtomicBool,
}
impl std::fmt::Display for GatedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "gated store")
    }
}
#[async_trait::async_trait]
impl ObjectStore for GatedStore {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(p, b, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if !o.head && p.as_ref().starts_with("apps/t/a/_assets/content/") {
            self.gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.open.acquire().await.unwrap().forget();
        }
        let mut got = self.inner.get_opts(p, o).await?;
        if self.split.load(std::sync::atomic::Ordering::SeqCst) {
            let object_store::GetResultPayload::Stream(stream) = std::mem::replace(
                &mut got.payload,
                object_store::GetResultPayload::Stream(Box::pin(futures_util::stream::empty())),
            ) else {
                unreachable!("memory store streams")
            };
            let all: Vec<Bytes> = stream.try_collect().await?;
            let chunks: Vec<object_store::Result<Bytes>> = all
                .concat()
                .chunks(4)
                .map(|c| Ok(Bytes::copy_from_slice(c)))
                .collect();
            got.payload = object_store::GetResultPayload::Stream(Box::pin(
                futures_util::stream::iter(chunks),
            ));
        }
        Ok(got)
    }
    fn delete_stream(
        &self,
        p: futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(p)
    }
    fn list(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(p)
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        a: &object_store::path::Path,
        b: &object_store::path::Path,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}
/// `state` reading from a gated copy of the fixture's contents.
async fn gated(state: &mut State) -> Arc<GatedStore> {
    let store = Arc::new(GatedStore {
        inner: Default::default(),
        gets: Default::default(),
        open: tokio::sync::Semaphore::new(0),
        split: Default::default(),
    });
    for bytes in [b"plain content".as_slice(), b"brotli", b"gzip"] {
        store
            .put(
                &format!("apps/t/a/_assets/content/{}", digest(bytes)).into(),
                bytes.to_vec().into(),
            )
            .await
            .unwrap();
    }
    state.current.as_mut().unwrap().app = crate::apps::AppRef::new(store.clone(), "", "t", "a");
    store
}
async fn gets_reach(store: &GatedStore, n: usize) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while store.gets.load(std::sync::atomic::Ordering::SeqCst) < n {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("bucket GETs did not start");
}
/// Bytes of every file in `dir` but the index record, temporary files included.
fn disk_bytes(dir: &std::path::Path) -> u64 {
    let Ok(files) = std::fs::read_dir(dir) else {
        return 0;
    };
    files
        .map(|f| f.unwrap())
        .filter(|f| f.file_name() != "indexes")
        .map(|f| f.metadata().unwrap().len())
        .sum()
}
async fn status_soon(state: &State, headers: &[(&str, &str)]) -> u16 {
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        response(state, "GET", "/", headers),
    )
    .await
    .expect("request waited instead of being answered")
    .status()
    .as_u16()
}
async fn body(res: Response<HyperOutgoingBody>) -> Bytes {
    res.into_body().collect().await.unwrap().to_bytes()
}

#[tokio::test]
async fn assets_concurrent_cold_fetches_stay_within_the_budget() {
    let (_dir, mut state) = fixture("front").await;
    let store = gated(&mut state).await;
    state.cache = Cache::new(18);
    let (a, b) = (state.clone(), state.clone());
    let plain = tokio::spawn(async move { response(&a, "GET", "/", &[]).await });
    let gzip =
        tokio::spawn(async move { response(&b, "GET", "/", &[("accept-encoding", "gzip")]).await });
    gets_reach(&store, 2).await;
    // 13 + 4 bytes are in flight: 6 more would pass the 18-byte budget.
    assert_eq!(status_soon(&state, &[("accept-encoding", "br")]).await, 503);
    store.open.add_permits(2);
    assert_eq!(
        body(plain.await.unwrap()).await,
        b"plain content".as_slice()
    );
    assert_eq!(body(gzip.await.unwrap()).await, b"gzip".as_slice());
    assert_eq!(disk_bytes(&state.dir), 17);
    assert_eq!(state.cache.inner.lock().unwrap().reserved, 0);
    assert_eq!(store.gets.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[tokio::test]
async fn assets_fetches_in_flight_are_bounded() {
    let (_dir, mut state) = fixture("front").await;
    let store = gated(&mut state).await;
    state.cache = Cache::with_slots(1024, 1);
    let a = state.clone();
    let plain = tokio::spawn(async move { response(&a, "GET", "/", &[]).await });
    gets_reach(&store, 1).await;
    assert_eq!(status_soon(&state, &[("accept-encoding", "br")]).await, 503);
    store.open.add_permits(1);
    assert_eq!(plain.await.unwrap().status(), 200);
    store.open.add_permits(1);
    assert_eq!(status_soon(&state, &[("accept-encoding", "br")]).await, 200);
}

/// `state` reading a correct-sized tampered "plain content", in 4-byte chunks.
async fn tampered(state: &mut State) -> Arc<GatedStore> {
    let store = gated(state).await;
    store
        .put(
            &format!("apps/t/a/_assets/content/{}", digest(b"plain content")).into(),
            b"wrong content".to_vec().into(),
        )
        .await
        .unwrap();
    store.split.store(true, std::sync::atomic::Ordering::SeqCst);
    store.open.add_permits(100);
    store
}

#[tokio::test]
async fn assets_object_larger_than_the_budget_never_reaches_disk() {
    let (_dir, mut state) = fixture("front").await;
    let store = gated(&mut state).await;
    state.cache = Cache::new(4);
    let a = state.clone();
    let plain = tokio::spawn(async move { response(&a, "GET", "/", &[]).await });
    gets_reach(&store, 1).await;
    assert!(
        std::fs::read_dir(&state.dir).map_or(true, |d| d.count() == 0),
        "a download of an oversized object left a file"
    );
    store.open.add_permits(1);
    let res = plain.await.unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(body(res).await, b"plain content".as_slice());
    assert_eq!(disk_bytes(&state.dir), 0);
    assert_eq!(state.cache.inner.lock().unwrap().bytes, 0);
    // A range of it would download all of it for a part: refused without a GET.
    let res = response(&state, "GET", "/", &[("range", "bytes=6-8")]).await;
    assert_eq!(res.status(), 503);
    assert_eq!(store.gets.load(std::sync::atomic::Ordering::SeqCst), 1);
    // Beyond what is verified in memory: refused without a GET.
    Arc::get_mut(&mut state.cache).unwrap().stage_max = 12;
    assert_eq!(status_soon(&state, &[]).await, 503);
    assert_eq!(store.gets.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn assets_tampered_content_in_chunks_emits_no_byte() {
    // Kept on disk (18 bytes) and verified in memory (4 bytes) alike.
    for limit in [18, 4] {
        let (_dir, mut state) = fixture("front").await;
        tampered(&mut state).await;
        state.cache = Cache::new(limit);
        let res = response(&state, "GET", "/", &[]).await;
        assert_eq!(res.status(), 503, "limit {limit}");
        let sent = body(res).await;
        assert!(
            !sent
                .windows(4)
                .any(|w| b"wrong content".windows(4).any(|v| v == w)),
            "content bytes escaped: {sent:?}"
        );
        assert_eq!(disk_bytes(&state.dir), 0);
        let entries = state.cache.inner.lock().unwrap();
        assert_eq!((entries.bytes, entries.reserved), (0, 0));
        assert!(entries.fetching.is_empty());
    }
}

#[tokio::test]
async fn assets_failed_fetch_releases_its_reservation() {
    let (_dir, mut state) = fixture("front").await;
    state.cache = Cache::new(13);
    // A digest mismatch.
    let tampered: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    tampered
        .put(
            &format!("apps/t/a/_assets/content/{}", digest(b"plain content")).into(),
            b"wrong content".to_vec().into(),
        )
        .await
        .unwrap();
    let good = state.current.as_ref().unwrap().app.clone();
    state.current.as_mut().unwrap().app = crate::apps::AppRef::new(tampered, "", "t", "a");
    assert_eq!(status_soon(&state, &[]).await, 503);
    assert_eq!(state.cache.inner.lock().unwrap().reserved, 0);
    assert_eq!(disk_bytes(&state.dir), 0);
    assert!(state.cache.inner.lock().unwrap().fetching.is_empty());
    // The whole budget is free for the next fetch.
    state.current.as_mut().unwrap().app = good;
    let res = response(&state, "GET", "/", &[]).await;
    assert_eq!(body(res).await, b"plain content".as_slice());
    assert_eq!(state.cache.inner.lock().unwrap().bytes, 13);
}

static WRITE_ENTERED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static WRITE_RELEASED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
fn blocking_write() {
    WRITE_ENTERED.store(true, std::sync::atomic::Ordering::SeqCst);
    while !WRITE_RELEASED.load(std::sync::atomic::Ordering::SeqCst) {
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn assets_request_cancelled_during_a_blocked_write_keeps_its_reservation() {
    let (_dir, mut state) = fixture("front").await;
    let mut cache = Cache::new(13);
    Arc::get_mut(&mut cache).unwrap().before_write = Some(blocking_write);
    state.cache = cache;
    let a = state.clone();
    let cancelled = tokio::spawn(async move { response(&a, "GET", "/", &[]).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !WRITE_ENTERED.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the write did not start");
    cancelled.abort();
    assert!(cancelled.await.unwrap_err().is_cancelled());
    // The write still holds the file: its bytes stay counted, and the path owned.
    {
        let entries = state.cache.inner.lock().unwrap();
        assert_eq!(entries.reserved, 13);
        assert!(
            entries
                .fetching
                .contains(&state.dir.join(digest(b"plain content")))
        );
    }
    // Another fetch cannot use the bytes meanwhile.
    assert_eq!(status_soon(&state, &[("accept-encoding", "br")]).await, 503);
    WRITE_RELEASED.store(true, std::sync::atomic::Ordering::SeqCst);
    // The download finishes on its own and fills the cache.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while state.cache.inner.lock().unwrap().bytes != 13 {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the cancelled download did not finish");
    let entries = state.cache.inner.lock().unwrap();
    assert_eq!(entries.reserved, 0);
    assert!(entries.fetching.is_empty());
    drop(entries);
    assert_eq!(disk_bytes(&state.dir), 13);
}

#[tokio::test]
async fn assets_download_that_panics_releases_its_reservation() {
    let (_dir, mut state) = fixture("front").await;
    let mut cache = Cache::new(13);
    Arc::get_mut(&mut cache).unwrap().before_write = Some(|| panic!("write failed"));
    state.cache = cache;
    assert_eq!(status_soon(&state, &[]).await, 503);
    let entries = state.cache.inner.lock().unwrap();
    assert_eq!((entries.bytes, entries.reserved), (0, 0));
    assert!(entries.fetching.is_empty());
    drop(entries);
    assert_eq!(disk_bytes(&state.dir), 0);
}

#[test]
fn register_neither_deletes_nor_admits_a_path_a_fetch_owns() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(digest(b"plain content"));
    let cache = Cache::new(13);
    // A fetch reserved the path and renamed its verified file in; it has not committed.
    let reservation = cache.reserve(13, true, &path).unwrap().unwrap();
    std::fs::write(&path, b"plain content").unwrap();
    // A restart beside it: with the budget held by the reservation, the file would not fit.
    cache.register(dir.path(), &Arc::from("t")).unwrap();
    assert!(path.exists(), "registration deleted a fetch's file");
    assert!(cache.inner.lock().unwrap().files.is_empty());
    // Corrupt bytes at an owned path are the fetch's to replace, not registration's.
    std::fs::write(&path, b"wrong content").unwrap();
    cache.register(dir.path(), &Arc::from("t")).unwrap();
    assert!(path.exists());
    std::fs::write(&path, b"plain content").unwrap();
    cache.commit(reservation, &Arc::from("t"));
    let entries = cache.inner.lock().unwrap();
    assert_eq!((entries.bytes, entries.reserved), (13, 0));
    assert!(entries.fetching.is_empty());
}

#[tokio::test]
async fn assets_entry_being_read_is_not_evicted() {
    let (_dir, mut state) = fixture("front").await;
    state.cache = Cache::new(18);
    let reading = response(&state, "GET", "/", &[]).await;
    assert_eq!(reading.status(), 200);
    // The open 13-byte file stays counted: 6 more bytes do not fit while it is read.
    assert_eq!(status_soon(&state, &[("accept-encoding", "br")]).await, 503);
    assert!(state.dir.join(digest(b"plain content")).exists());
    assert_eq!(body(reading).await, b"plain content".as_slice());
    assert_eq!(status_soon(&state, &[("accept-encoding", "br")]).await, 200);
    assert!(!state.dir.join(digest(b"plain content")).exists());
    assert_eq!(disk_bytes(&state.dir), 6);
}

#[tokio::test]
async fn assets_refused_fetch_evicts_nothing() {
    for cache in [Cache::with_slots(19, 1), Cache::new(18)] {
        let (_dir, mut state) = fixture("front").await;
        let store = gated(&mut state).await;
        state.cache = cache;
        store.open.add_permits(1);
        let warm = response(&state, "GET", "/", &[("accept-encoding", "gzip")]).await;
        assert_eq!(body(warm).await, b"gzip".as_slice());
        let a = state.clone();
        let plain = tokio::spawn(async move { response(&a, "GET", "/", &[]).await });
        gets_reach(&store, 2).await;
        // No slot, or no room once the 13 bytes in flight are counted: refused, and
        // the warm entry stays.
        assert_eq!(status_soon(&state, &[("accept-encoding", "br")]).await, 503);
        assert!(state.dir.join(digest(b"gzip")).exists());
        store.open.add_permits(1);
        assert_eq!(plain.await.unwrap().status(), 200);
    }
}

/// A `%` escape in an asset's path takes two hex digits, never a sign.
#[test]
fn an_escape_is_two_hex_digits() {
    assert_eq!(decode("a%20b").as_deref(), Some("a b"));
    for bad in ["a%+4", "a%-4", "a%4", "a%zz"] {
        assert_eq!(decode(bad), None, "{bad}");
    }
}

async fn site(mode: &str, rules: &str) -> (tempfile::TempDir, State) {
    let (dir, mut state) = fixture(mode).await;
    let current = state.current.as_mut().unwrap();
    let mut index = (*current.index).clone();
    for name in [
        "about.html",
        "dir.html",
        "both",
        "both.html",
        "docs/a",
        "docs",
        "docs-old/a",
    ] {
        index
            .files
            .insert(name.into(), index.files["index.html"].clone());
    }
    let text = String::from_utf8(index.bytes())
        .unwrap()
        .replace("assets 1", "assets 3")
        .replace("front-first", &format!("{rules}front-first"));
    current.index = Arc::new(Index::parse(text.as_bytes()).unwrap());
    (dir, state)
}

const HEADERS: &str = "html-extension true\nheader / x-page root\nheader / cache-control private\nheader / expires 0\nheader /docs/ x-page docs\nheader /docs/ x-doc yes\n";

#[tokio::test]
async fn site_headers_follow_the_request_on_all_file_answers() {
    for (mode, path, method, headers, status, page) in [
        ("front", "/about?q", "GET", vec![], 200, "root"),
        ("front", "/about.html", "HEAD", vec![], 200, "root"),
        (
            "front",
            "/docs/a",
            "GET",
            vec![("range", "bytes=1-2")],
            206,
            "docs",
        ),
        (
            "front",
            "/docs/a",
            "GET",
            vec![("if-none-match", "*")],
            304,
            "docs",
        ),
        ("front", "/docs", "GET", vec![], 200, "root"),
        ("front", "/docs-old/a", "GET", vec![], 200, "root"),
        (
            "spa",
            "/docs/lost",
            "GET",
            vec![("accept", "text/html")],
            200,
            "docs",
        ),
        ("404", "/docs/lost", "GET", vec![], 404, "docs"),
    ] {
        let (_dir, state) = site(mode, HEADERS).await;
        let res = response(&state, method, path, &headers).await;
        assert_eq!(res.status(), status, "{path}");
        assert_eq!(res.headers()["x-page"], page);
        assert_eq!(res.headers().get_all("x-page").iter().count(), 1);
        assert_eq!(res.headers().contains_key("x-doc"), page == "docs");
        // A page sent for a missing file keeps the server's caching.
        let (cache, expires) = match (mode, path) {
            ("spa", _) => ("no-cache", false),
            ("404", _) => ("no-store", false),
            _ => ("private", true),
        };
        assert_eq!(res.headers()["cache-control"], cache, "{path}");
        assert_eq!(res.headers().contains_key("expires"), expires, "{path}");
        assert_eq!(res.headers()["x-content-type-options"], "nosniff");
        assert!(res.headers().contains_key("etag"));
        if method == "HEAD" {
            assert_eq!(res.headers()["content-length"], "13");
        }
        let body = res.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(
            body,
            if status == 304 || method == "HEAD" {
                ""
            } else if status == 206 {
                "la"
            } else {
                "plain content"
            }
        );
    }
}

#[tokio::test]
async fn site_redirect_order_queries_and_checked_suffixes() {
    let rules = format!(
        "{HEADERS}redirect /api/old/%2A /new/%2A 308\nredirect /old/%2A /%2A 308\nredirect /old/book/%2A https%3A//site.example/new/%2A%3Fx%3D1 302\nredirect /old/book/a /one 301\nredirect /temp /two 307\n"
    );
    let (_dir, state) = site("front", &rules).await;
    for (from, to, status) in [
        ("/old/book/a?old=1", "/one?old=1", 301),
        ("/old/book/b?old=1", "https://site.example/new/b?x=1", 302),
        ("/old/", "/", 308),
        ("/old/a/b%20c?x=a%26b&z=1", "/a/b%20c?x=a%26b&z=1", 308),
        ("/old/@evil.example", "/%40evil.example", 308),
        ("/old/%40evil.example", "/%40evil.example", 308),
        (
            "/old/%252F%252Fevil.example",
            "/%252F%252Fevil.example",
            308,
        ),
        ("/old/a%3Fb%23c", "/a%3Fb%23c", 308),
        ("/old/https:evil.example", "/https%3Aevil.example", 308),
        ("/temp", "/two", 307),
    ] {
        for method in ["GET", "HEAD"] {
            let res = response(&state, method, from, &[("host", "evil.example")]).await;
            assert_eq!(res.status(), status);
            assert_eq!(res.headers()["location"], to);
            assert!(!res.headers().contains_key("x-page"));
            assert!(
                res.into_body()
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes()
                    .is_empty()
            );
        }
    }
    let mut matched = Vec::new();
    for path in [
        "/old//evil.example",
        "/old/%2F%2Fevil.example",
        "/old/\\evil.example",
        "/old/%5Cevil.example",
        "/old/%0D",
        "/old/%0A",
        "/old/%0d%0aLocation:evil",
        "/old/../x",
        "/old/%2e%2e/x",
        "/old/%ff",
        "/old",
        "/older/a",
        "/api/old/a",
        "/api/a",
        "/actor/c/x",
        "/_wasmkeep/ready",
    ] {
        if state
            .answer(&Request::get(path).body(()).unwrap())
            .await
            .is_some()
        {
            matched.push(path);
        }
    }
    assert!(
        matched.is_empty(),
        "unexpected asset answers for {matched:?}"
    );
    for req in [
        Request::post("/old/a"),
        Request::get("/old/a").header("upgrade", "websocket"),
    ] {
        assert!(state.answer(&req.body(()).unwrap()).await.is_none());
    }
}

#[tokio::test]
async fn site_extension_uses_the_actual_file_after_exact_and_directory() {
    let (dir, state) = site("404", HEADERS).await;
    let mut index = (*state.index().unwrap()).clone();
    index.files.remove("docs");
    for name in index.files.keys() {
        let path = dir.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, name).unwrap();
    }
    let local = Local::new(dir.path(), index.clone()).unwrap();
    let state = state.with_local(Some(local.clone()));
    for (path, status, body) in [
        ("/both", 200, "both"),
        ("/about", 200, "about.html"),
        ("/about.html", 200, "about.html"),
        ("/about/", 404, "404.html"),
        ("/dir", 308, ""),
        ("/dir/", 200, "dir/index.html"),
    ] {
        let res = response(&state, "GET", path, &[]).await;
        assert_eq!(res.status(), status, "{path}");
        assert_eq!(res.headers().contains_key("x-page"), status != 308);
        assert_eq!(res.into_body().collect().await.unwrap().to_bytes(), body);
    }
    let text = String::from_utf8(index.bytes()).unwrap();
    local.replace(
        Index::parse(text.replace("extension true", "extension false").as_bytes()).unwrap(),
    );
    assert_eq!(response(&state, "GET", "/about", &[]).await.status(), 404);
}

/// A name without `.html` can be another file's in a later version, which the check of an
/// immutable folder does not see: no browser may keep what was found that way for a year. The
/// address of a folder is always that of its `index.html`, whose bytes that check holds.
#[tokio::test]
async fn only_a_file_asked_for_by_its_own_name_is_immutable() {
    let (_dir, mut state) = site("404", "html-extension true\n").await;
    let current = state.current.as_mut().unwrap();
    let mut index = (*current.index).clone();
    for name in ["docs/about.html", "docs/index.html", "docs/dir/index.html"] {
        index
            .files
            .insert(name.into(), index.files["index.html"].clone());
    }
    index.immutable.insert("docs/".into());
    current.index = Arc::new(index);
    let year = "public, max-age=31536000, immutable";
    for (path, status, cache) in [
        ("/docs/about.html", 200, year),
        ("/docs/about", 200, "public, max-age=0, must-revalidate"),
        ("/docs/", 200, year),
        ("/docs/dir", 308, "no-cache"),
    ] {
        let res = response(&state, "GET", path, &[]).await;
        assert_eq!(res.status(), status, "{path}");
        assert_eq!(res.headers()["cache-control"], cache, "{path}");
    }
}

#[tokio::test]
async fn legacy_assets_keep_their_bytes_and_answers() {
    let (_dir, mut state) = fixture("404").await;
    for form in [1, 2] {
        let current = state.current.as_mut().unwrap();
        let mut index = (*current.index).clone();
        index
            .files
            .insert("about.html".into(), index.files["index.html"].clone());
        if form == 2 {
            index.protected.insert(
                "old".into(),
                Protected {
                    seq: 1,
                    digest: digest(b"x"),
                },
            );
        }
        let bytes = index.bytes();
        assert!(bytes.starts_with(format!("wasmkeep-assets {form}\n").as_bytes()));
        current.index = Arc::new(Index::parse(&bytes).unwrap());
        assert_eq!(current.index.bytes(), bytes);
        assert_eq!(response(&state, "GET", "/about", &[]).await.status(), 404);
        assert_eq!(
            response(&state, "GET", "/about.html", &[]).await.status(),
            200
        );
    }
}
