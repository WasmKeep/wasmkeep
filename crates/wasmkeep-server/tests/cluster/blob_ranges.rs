//! `Range` and `HEAD` on download links: the same answers from a node with a bucket, from
//! one without, and from the bucket itself at a presigned link.

use super::*;

const TEN: &str = "0123456789";

/// What a client can tell an answer by.
#[derive(Debug, PartialEq)]
struct Answer {
    status: u16,
    length: Option<String>,
    range: Option<String>,
    /// Of an answer that carries the file.
    body: Option<String>,
    etag: bool,
    accept: Option<String>,
}

async fn ask(method: &str, url: &str, headers: &[(&str, &str)]) -> (Answer, String) {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut req = client.request(method.parse().unwrap(), url);
    for (name, value) in headers {
        req = req.header(*name, *value);
    }
    let r = req.send().await.unwrap();
    let header = |name: &str| {
        let value = r.headers().get(name)?;
        Some(value.to_str().unwrap().to_owned())
    };
    let found = r.status().is_success();
    let etag = header("etag").unwrap_or_default();
    let mut answer = Answer {
        status: r.status().as_u16(),
        length: header("content-length").filter(|_| found),
        range: header("content-range"),
        body: None,
        etag: found && !etag.is_empty(),
        accept: header("accept-ranges").filter(|_| found),
    };
    let body = r.text().await.unwrap();
    answer.body = found.then_some(body);
    (answer, etag)
}

fn whole(body: &str) -> Answer {
    Answer {
        status: 200,
        length: Some(body.len().to_string()),
        range: None,
        body: Some(body.into()),
        etag: true,
        accept: Some("bytes".into()),
    }
}

fn part(range: &str, body: &str) -> Answer {
    Answer {
        status: 206,
        range: Some(range.into()),
        ..whole(body)
    }
}

fn past_the_end(size: usize) -> Answer {
    Answer {
        status: 416,
        length: None,
        range: Some(format!("bytes */{size}")),
        body: None,
        etag: false,
        accept: None,
    }
}

/// Asks the links `ten` and `empty` for ranges of every kind.
async fn ranges(who: &str, ten: &str, empty: &str) {
    let (plain, etag) = ask("GET", ten, &[]).await;
    assert_eq!(plain, whole(TEN), "{who}");
    assert!(
        etag.starts_with('"') && etag.ends_with('"'),
        "{who}: {etag}"
    );
    let cases = [
        ("bytes=0-0", part("bytes 0-0/10", "0")),
        ("bytes=2-5", part("bytes 2-5/10", "2345")),
        ("bytes=7-", part("bytes 7-9/10", "789")),
        ("bytes=-3", part("bytes 7-9/10", "789")),
        ("bytes=-20", part("bytes 0-9/10", TEN)),
        ("bytes=8-100", part("bytes 8-9/10", "89")),
        ("bytes=10-", past_the_end(10)),
        ("bytes=10-12", past_the_end(10)),
        // Not a range, or several: the whole file.
        ("bytes=5-2", whole(TEN)),
        ("bytes=x-", whole(TEN)),
        ("bytes=0-1,4-5", whole(TEN)),
    ];
    for (range, want) in cases {
        assert_eq!(ask_range(ten, range).await, want, "{who}: {range}");
    }
    assert_eq!(ask("GET", empty, &[]).await.0, whole(""), "{who}: empty");
    for (range, want) in [
        ("bytes=0-", past_the_end(0)),
        ("bytes=0-0", past_the_end(0)),
        ("bytes=-1", whole("")),
    ] {
        assert_eq!(ask_range(empty, range).await, want, "{who}: empty, {range}");
    }
}

async fn ask_range(url: &str, range: &str) -> Answer {
    let (mut got, _) = ask("GET", url, &[("range", range)]).await;
    if got.status == 416 {
        // moto says no size; every node does.
        let node = url.contains("/_wasmkeep/");
        assert!(got.range.is_some() || !node, "{range}: {got:?}");
        let size = if url.contains("empty") { 0 } else { 10 };
        got.range.get_or_insert(format!("bytes */{size}"));
    }
    got
}

/// What the tests' S3 server does not know: another unit than bytes, which RFC 9110 has
/// ignored, and `If-Range`: the part if the file is still the one its ETag names, else all of it.
async fn if_range(who: &str, ten: &str) {
    assert_eq!(ask_range(ten, "lines=0-1").await, whole(TEN), "{who}");
    let (_, etag) = ask("GET", ten, &[]).await;
    for (condition, same) in [
        (etag.as_str(), true),
        ("\"another\"", false),
        ("Sat, 01 Jan 2000 00:00:00 GMT", false),
    ] {
        let headers = [("range", "bytes=2-5"), ("if-range", condition)];
        let want = if same {
            part("bytes 2-5/10", "2345")
        } else {
            whole(TEN)
        };
        let (got, _) = ask("GET", ten, &headers).await;
        assert_eq!(got, want, "{who}: If-Range {condition}");
    }
}

/// `HEAD`: what `GET` of the whole file says, a range or none.
async fn head(who: &str, ten: &str) {
    let (_, etag) = ask("GET", ten, &[]).await;
    for headers in [&[][..], &[("range", "bytes=2-5")]] {
        let (got, same) = ask("HEAD", ten, headers).await;
        let want = Answer {
            body: Some(String::new()),
            ..whole(TEN)
        };
        assert_eq!((got, &same), (want, &etag), "{who}: HEAD {headers:?}");
    }
}

/// Writes both files, and gives a link of `node` to each.
async fn files(node: &Node) -> [String; 2] {
    for (key, body) in [("ten", TEN), ("empty", "")] {
        let r = call(
            node.addr,
            "PUT",
            &format!("{A}/b/{key}"),
            "",
            body.as_bytes(),
        )
        .await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    let link = async |key: &str| {
        let path = make_link(node, &format!("/link/{key}")).await;
        format!("http://{}{path}", node.addr)
    };
    [link("ten").await, link("empty").await]
}

#[tokio::test(flavor = "multi_thread")]
async fn a_link_answers_a_range_alike_with_and_without_a_bucket() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let with = blob_node("a", d1.path(), &store).await;
    let without = blob_node_with(None, d2.path()).await;
    settle().await;
    for (who, node) in [("with a bucket", &with), ("without", &without)] {
        let [ten, empty] = files(node).await;
        ranges(who, &ten, &empty).await;
        if_range(who, &ten).await;
        head(who, &ten).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_a_node_link_answers_a_range_as_a_presigned_link_does() {
    use futures_util::TryStreamExt as _;
    use object_store::signer::Signer as _;
    super::super::s3::run_at("blob-ranges", async |store, s3, prefix| {
        let d = tempfile::tempdir().unwrap();
        let node = blob_node("a", d.path(), &store).await;
        settle().await;
        let [ten, empty] = files(&node).await;
        ranges("a node link", &ten, &empty).await;
        if_range("a node link", &ten).await;
        head("a node link", &ten).await;

        let all: Vec<_> = store.list(None).try_collect().await.unwrap();
        let mut signed = Vec::new();
        for size in [10, 0] {
            let file = |m: &&object_store::ObjectMeta| {
                m.location.as_ref().contains("/blobs/") && m.size == size
            };
            let file = all.iter().find(file).unwrap();
            let at = object_store::path::Path::from(format!("{prefix}/{}", file.location));
            let life = Duration::from_secs(60);
            let url = s3.signed_url("GET".parse().unwrap(), &at, life).await;
            signed.push(url.unwrap().to_string());
        }
        // Signed for `GET`, which is all it takes.
        ranges("a presigned link", &signed[0], &signed[1]).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn past_the_limit_of_open_downloads_a_link_says_retry_until_one_ends() {
    let page = || wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default());
    let open = || {
        let page = page();
        let line = page
            .lines()
            .find_map(|l| l.strip_prefix("wasmkeep_blob_downloads_open "));
        line.unwrap().to_owned()
    };
    let d = tempfile::tempdir().unwrap();
    let node = blob_node_with(None, d.path()).await;
    // More than the sockets between the two take.
    let big = vec![b'x'; 16 << 20];
    let r = call(node.addr, "PUT", &format!("{A}/b/big"), "", &big).await;
    assert_eq!(r.status, 200, "{}", r.body);
    let path = make_link(&node, "/link/big").await;
    wasmkeep_server::blobs::limit_open_downloads(std::num::NonZeroUsize::MIN);

    let mut slow = TcpStream::connect(node.addr).await.unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: t\r\n\r\n");
    slow.write_all(req.as_bytes()).await.unwrap();
    let mut first = [0; 12];
    slow.read_exact(&mut first).await.unwrap();
    assert_eq!(&first, b"HTTP/1.1 200");
    assert_eq!(open(), "1");

    let url = format!("http://{}{path}", node.addr);
    let get = async || {
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let r = client.get(&url).header("range", "bytes=0-3").send();
        let r = r.await.unwrap();
        (r.status().as_u16(), r.headers().contains_key("retry-after"))
    };
    assert_eq!(get().await, (503, true));
    // It has no body to keep open.
    assert_eq!(ask("HEAD", &url, &[]).await.0.status, 200);
    drop(slow);
    eventually("the place of the one that went is free", async || {
        get().await == (206, false)
    })
    .await;
    eventually("none is open", async || open() == "0").await;
    let full = |l: &str| {
        l.starts_with("wasmkeep_blob_node_link_requests_total")
            && l.contains("\"full\"")
            && !l.ends_with(" 0")
    };
    assert!(page().lines().any(full));
}
