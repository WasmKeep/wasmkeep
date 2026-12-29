//! The client against the examples of the S3 documentation, another signer, a server that
//! says what each test needs, and an S3 server where one is named (scripts/s3-suites.sh).

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::time::Instant;

use super::super::Failure;
use super::super::policy::{ConnectFailure, ConnectPolicy};
use super::client::{Call, Condition, Connection};
use super::key::{Key, decode, encode};
use super::sign::{self, Link, Moment};
use super::target::{Style, Target};
use super::{Error, answer as document};

#[path = "../../../tests/support/skips.rs"]
mod skips;

const SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

/// The bucket of the documentation's examples.
fn example() -> Target {
    let url = format!(
        "s3://AKIAIOSFODNN7EXAMPLE:{SECRET}@s3.amazonaws.com/examplebucket?region=us-east-1&style=host"
    );
    Target::parse("docs", &url).unwrap()
}

/// 24 May 2013, as there.
fn then() -> Moment {
    Moment::at(1_369_353_600)
}

// ---- the URL

#[test]
fn a_url_is_split_at_its_last_at() {
    let url = "s3://KEY:a/b+c:d/e==@minio.example:9000/my-bucket/some/pre%40fix?region=eu-1";
    let target = Target::parse("b", url).unwrap();
    assert_eq!(target.secret.reveal(), "a/b+c:d/e==");
    assert_eq!((target.host.as_str(), target.port), ("minio.example", 9000));
    assert_eq!(target.bucket, "my-bucket");
    assert_eq!(target.prefix, "some/pre@fix/");
    assert_eq!(target.region, "eu-1");
    assert_eq!((target.style, target.plain), (Style::Path, false));
    assert_eq!(target.authority(), "minio.example:9000");

    for (url, authority) in [
        ("s3://K:s@h.example/bkt?region=r", "h.example"),
        ("s3://K:s@h.example:443/bkt?region=r", "h.example"),
        ("s3://K:s@h.example:80/bkt?region=r", "h.example:80"),
        ("s3+http://K:s@h.example/bkt/?region=r", "h.example"),
        ("s3+http://K:s@h.example:443/bkt?region=r", "h.example:443"),
        ("s3+http://K:s@[::1]:9000/bkt?region=r", "[::1]:9000"),
        (
            "s3://K:s@h.example/bkt?style=host&region=r",
            "bkt.h.example",
        ),
    ] {
        assert_eq!(Target::parse("b", url).unwrap().authority(), authority);
    }
}

#[test]
fn a_url_that_is_not_understood_is_refused_without_a_word_of_it() {
    for (url, why) in [
        ("https://K:hunter2@h/bkt?region=r", "is not an s3://"),
        ("s3://h.example/hunter2?region=r", "has no key id"),
        ("s3://hunter2@h.example/bkt?region=r", "has no secret"),
        (
            "s3://K:@h.example/bkt?region=r",
            "has a secret that is empty",
        ),
        ("s3://K:hunter2 @h.example/bkt?region=r", "or not printable"),
        ("s3://:hunter2@h.example/bkt?region=r", "has a key id"),
        ("s3://K:hunter2@/bkt?region=r", "names no host"),
        ("s3://K:hunter2@h.example?region=r", "names no bucket"),
        ("s3://K:hunter2@h.example/?region=r", "is no bucket's name"),
        (
            "s3://K:hunter2@h.example/b/..?region=r",
            "is no bucket's name",
        ),
        (
            "s3://K:hunter2@h.example/bkt/a/../b?region=r",
            "a prefix with `.`",
        ),
        (
            "s3://K:hunter2@h.example/bkt/%2e%2e/b?region=r",
            "a prefix with `.`",
        ),
        (
            "s3://K:hunter2@h.example/bkt/%zz?region=r",
            "does not decode",
        ),
        (
            "s3://K:hunter2@h.example/bkt/a@b?region=r",
            "in the prefix write %40",
        ),
        (
            "s3://K:hun@ter2@h.example/bkt?region=r",
            "more than one `@`",
        ),
        ("s3://K:hunter2@h.example/bkt", "names no region"),
        ("s3://K:hunter2@h.example/bkt?region=", "names no region"),
        ("s3://K:hunter2@h.example/bkt?region=r&region=r", "twice"),
        (
            "s3://K:hunter2@h.example/bkt?region=r&style=v",
            "a style other",
        ),
        (
            "s3://K:hunter2@h.example/bkt?region=r&session_token=x",
            "an unknown",
        ),
        ("s3://K:hunter2@h.example/bkt?region=r#x", "has a fragment"),
        ("s3://K:hunter2@h.example:0/bkt?region=r", "a port that"),
        ("s3://K:hunter2@h%2f/bkt?region=r", "a percent-encoded host"),
        (
            "s3://K:hunter2@10.0.0.1/bkt?region=r&style=host",
            "an address",
        ),
        (
            "s3://K:hunter2@h.example/b.kt?region=r&style=host",
            "in the bucket's name",
        ),
    ] {
        let said = Target::parse("photos", url).unwrap_err().to_string();
        assert!(
            said.contains(why) && said.contains("photos"),
            "{url}: {said}"
        );
        assert!(
            !said.contains("hunter2") && !said.contains("h.example"),
            "{said}"
        );
    }
}

#[test]
fn nothing_prints_a_part_of_a_target() {
    let target = example();
    let said = format!("{target:?} {:?} {:#?}", target.secret, Some(&target));
    for part in [SECRET, "AKIA", "amazonaws", "examplebucket", "us-east-1"] {
        assert!(!said.contains(part), "{said}");
    }
}

// ---- keys

#[test]
fn keys_are_written_as_the_vectors_have_them() {
    let mut seen = 0;
    for line in include_str!("key-vectors.txt").lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        let (key, want) = line.rsplit_once("  ").unwrap();
        let key: String = serde_json::from_str(key).unwrap();
        let got = match Key::under("in/", &key) {
            Ok(key) => key.encoded(),
            Err(why) => format!("refused: {why}"),
        };
        assert_eq!(got, want, "{key:?}");
        seen += 1;
        // And back, as a listing has it.
        if !want.starts_with("refused") {
            assert_eq!(decode(want).unwrap(), format!("in/{key}"));
        }
    }
    assert_eq!(seen, 32);
    assert!(Key::under("in/", &"é".repeat(511)).is_err(), "1,025 bytes");
    assert!(Key::under("in/", &"a".repeat(1_021)).is_ok());
    assert_eq!(decode("a+b%2Bc").as_deref(), Some("a b+c"));
    for odd in ["%", "%2", "%zz", "%+1", "%ff"] {
        assert_eq!(decode(odd), None, "{odd}");
    }
}

// ---- signatures

/// The examples of "Signature Calculations for the Authorization Header" in the S3 API
/// reference.
#[test]
fn a_request_is_signed_as_in_the_documentation() {
    let target = example();
    let host = ("host", target.authority());
    let empty = sign::sha256(b"");
    let date = ("x-amz-date", "20130524T000000Z".to_owned());
    let hash = |of: &str| ("x-amz-content-sha256", of.to_owned());
    let body = sign::sha256(b"Welcome to Amazon S3.");
    let list = sign::query(&[("prefix", "J"), ("max-keys", "2")]);
    let cases = [
        (
            "GET",
            "/test.txt",
            "",
            vec![
                host.clone(),
                ("range", "bytes=0-9".into()),
                hash(&empty),
                date.clone(),
            ],
            &empty,
            "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41",
        ),
        (
            "PUT",
            "/test%24file.text",
            "",
            vec![
                ("date", "Fri, 24 May 2013 00:00:00 GMT".into()),
                host.clone(),
                hash(&body),
                date.clone(),
                ("x-amz-storage-class", "REDUCED_REDUNDANCY".into()),
            ],
            &body,
            "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd",
        ),
        (
            "GET",
            "/",
            list.as_str(),
            vec![host, hash(&empty), date],
            &empty,
            "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7",
        ),
    ];
    for (method, path, query, headers, payload, want) in cases {
        let request = sign::Request {
            method,
            path,
            query,
            headers: &headers,
            payload,
        };
        let said = sign::authorization(&target, &then(), &request);
        assert!(
            said.ends_with(&format!("Signature={want}")),
            "{path}: {said}"
        );
        assert!(
            said.contains("Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, ")
        );
        assert!(!said.contains(SECRET));
    }
}

/// The example of "Authenticating Requests: Using Query Parameters".
#[test]
fn a_link_is_signed_as_in_the_documentation() {
    let link = Link::Download {
        content_type: None,
        content_disposition: None,
    };
    let url = sign::presigned_for_a_day(&example(), &then(), "test.txt", &link).unwrap();
    let want = "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404";
    assert!(url.ends_with(&format!("&X-Amz-Signature={want}")), "{url}");
}

/// A link by `object_store`, with what its signer takes of ours: all but the length.
#[tokio::test]
async fn another_signer_signs_the_same_link() {
    use object_store::signer::{SignedUrlOptions, Signer as _};
    let store = object_store::aws::AmazonS3Builder::new()
        .with_bucket_name("examplebucket")
        .with_region("us-east-1")
        .with_endpoint("https://examplebucket.s3.amazonaws.com")
        .with_virtual_hosted_style_request(true)
        .with_access_key_id("AKIAIOSFODNN7EXAMPLE")
        .with_secret_access_key(SECRET)
        .build()
        .unwrap();
    let named = "attachment; filename=\"a&b.jpg\"";
    let options = SignedUrlOptions::new().with_query([
        ("response-content-type", "image/jpeg"),
        ("response-content-disposition", named),
    ]);
    let path = object_store::path::Path::parse("a b/x+y.jpg").unwrap();
    let theirs = store
        .signed_url_opts(http::Method::GET, &path, Duration::from_secs(300), &options)
        .await
        .unwrap();
    let query: std::collections::BTreeMap<_, _> = theirs.query_pairs().collect();
    let link = Link::Download {
        content_type: Some("image/jpeg"),
        content_disposition: Some(named),
    };
    let at = Moment::at(seconds(&query["X-Amz-Date"]));
    let ours = sign::presigned(&example(), &at, "a b/x+y.jpg", &link, 300).unwrap();
    let signature = format!("&X-Amz-Signature={}", query["X-Amz-Signature"]);
    assert!(ours.ends_with(&signature), "{ours}\n{theirs}");
}

#[test]
fn a_link_signs_one_request_on_one_object() {
    let target = example();
    let key = "a b/ü?.jpg";
    let link = |link: &Link<'_>, seconds| sign::presigned(&target, &then(), key, link, seconds);
    let plain = Link::Download {
        content_type: None,
        content_disposition: None,
    };
    let url = link(&plain, 300).unwrap();
    let begin = "https://examplebucket.s3.amazonaws.com/a%20b/%C3%BC%3F.jpg?X-Amz-Algorithm=\
                 AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2F\
                 aws4_request&X-Amz-Date=20130524T000000Z&X-Amz-Expires=300&X-Amz-SignedHeaders=host&\
                 X-Amz-Signature=";
    assert!(url.starts_with(begin), "{url}");
    assert!(!url.contains(SECRET));

    let named = Link::Download {
        content_type: Some("image/jpeg"),
        content_disposition: Some("attachment; filename=\"a&b.jpg\""),
    };
    let url = link(&named, 300).unwrap();
    assert!(
        url.contains("&response-content-disposition=attachment%3B%20filename%3D%22a%26b.jpg%22&")
    );
    assert!(url.contains("&response-content-type=image%2Fjpeg&X-Amz-Signature="));

    let upload = |content_type| Link::Upload {
        size: 5,
        content_type,
    };
    let url = link(&upload("video/mp4"), 900).unwrap();
    assert!(url.contains("X-Amz-SignedHeaders=content-length%3Bcontent-type%3Bhost&"));
    assert!(
        !url.contains("video"),
        "it is the uploader's to send: {url}"
    );
    // Another size is another signature.
    let six = Link::Upload {
        size: 6,
        content_type: "video/mp4",
    };
    assert_ne!(link(&six, 900).unwrap(), url);

    assert!(link(&upload(""), 900).is_err(), "no type");
    assert!(link(&upload("a\r\nb: c"), 900).is_err());
    // Under the binding's prefix, and nowhere else.
    let under = Target {
        prefix: "in/".to_owned(),
        ..example()
    };
    let url = sign::presigned(&under, &then(), "a", &plain, 300).unwrap();
    assert!(
        url.starts_with("https://examplebucket.s3.amazonaws.com/in/a?"),
        "{url}"
    );
    assert!(sign::presigned(&under, &then(), "../a", &plain, 300).is_err());
    for seconds in [0, 3_601, u32::MAX] {
        assert!(link(&plain, seconds).is_err(), "{seconds}");
    }
}

/// Every vector's key, signed by `object_store` and by us at the same moment.
#[test]
fn another_signer_signs_the_same() {
    let credential = object_store::aws::AwsCredential {
        key_id: "AKIAIOSFODNN7EXAMPLE".into(),
        secret_key: SECRET.into(),
        token: None,
    };
    let signer = object_store::aws::AwsAuthorizer::new(&credential, "s3", "us-east-1");
    let target = example();
    for line in include_str!("key-vectors.txt").lines() {
        let Some((key, path)) = line.rsplit_once("  ").filter(|_| line.starts_with('"')) else {
            continue;
        };
        if path.starts_with("refused") {
            continue;
        }
        let query = sign::query(&[("list-type", "2"), ("prefix", key), ("start-after", "é+ /")]);
        let url = format!("https://{}/{path}?{query}", target.authority());
        let mut theirs = http::Request::builder()
            .method("PUT")
            .uri(url)
            .header("content-type", "text/plain;  charset=utf-8")
            .header("if-none-match", "*")
            .body(object_store::client::HttpRequestBody::from(Bytes::from(
                "tea",
            )))
            .unwrap();
        signer.try_authorize(&mut theirs, None).unwrap();
        let sent = |name: &str| theirs.headers()[name].to_str().unwrap().to_owned();
        let at = seconds(&sent("x-amz-date"));
        let headers = [
            ("content-type", "text/plain;  charset=utf-8".to_owned()),
            ("host", target.authority()),
            ("if-none-match", "*".to_owned()),
            ("x-amz-content-sha256", sign::sha256(b"tea")),
            ("x-amz-date", sent("x-amz-date")),
        ];
        let request = sign::Request {
            method: "PUT",
            path: &format!("/{path}"),
            query: &query,
            headers: &headers,
            payload: &headers[3].1,
        };
        let ours = sign::authorization(&target, &Moment::at(at), &request);
        assert_eq!(ours, sent("authorization"), "{key}");
    }
}

/// `20130524T000000Z` in seconds.
fn seconds(date: &str) -> u64 {
    let part = |from: usize, len: usize| date[from..from + len].to_owned();
    let text = format!(
        "{}-{}-{}T{}:{}:{}Z",
        part(0, 4),
        part(4, 2),
        part(6, 2),
        part(9, 2),
        part(11, 2),
        part(13, 2)
    );
    document::rfc3339(&text).unwrap() / 1_000
}

#[test]
fn a_time_is_read_as_it_is_written() {
    assert_eq!(document::rfc3339("1970-01-01T00:00:00Z"), Some(0));
    assert_eq!(
        document::rfc3339("2013-05-24T00:00:00.123456Z"),
        Some(1_369_353_600_123)
    );
    assert_eq!(
        document::http_date("Fri, 24 May 2013 00:00:00 GMT"),
        Some(1_369_353_600_000)
    );
    // Each day of 131 years, the leap ones among them.
    let day_in_ms = 86_400_000;
    for day in 0..48_000 {
        let (year, month, of_month) = document::civil(day);
        let text = format!("{year:04}-{month:02}-{of_month:02}T23:59:59Z");
        assert_eq!(
            document::rfc3339(&text),
            Some((day + 1) * day_in_ms - 1_000),
            "{text}"
        );
    }
    for odd in [
        "",
        "2013-05-24",
        "2013-02-30T00:00:00Z",
        "2013-13-01T00:00:00Z",
        "2013-00-01T00:00:00Z",
        "1969-12-31T23:59:59Z",
        "2013-05-24T24:00:00Z",
        "2013-05-24T00:00:00+02:00",
        "99999999999999999999-01-01T00:00:00Z",
        "2013-05-+4T00:00:00Z",
    ] {
        assert_eq!(document::rfc3339(odd), None, "{odd}");
    }
    for odd in [
        "",
        "Fri, 24 Mai 2013 00:00:00 GMT",
        "24 May 2013 00:00:00 GMT",
        "Fri, 24 May 2013 00:00:00 CET",
    ] {
        assert_eq!(document::http_date(odd), None, "{odd}");
    }
}

// ---- the two documents

fn listing(inner: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult \
         xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>b</Name>{inner}</ListBucketResult>"
    )
}

fn entry(key: &str) -> String {
    format!(
        "<Contents><Key>{key}</Key><LastModified>2013-05-24T00:00:00.000Z</LastModified>\
         <ETag>&quot;abc&quot;</ETag><Size>7</Size><Owner><ID>x</ID></Owner></Contents>"
    )
}

#[test]
fn list_flags_do_not_default_on_malformed_values() {
    for (flag, more) in [("1", true), ("0", false), ("true", true), ("false", false)] {
        let xml = listing(&format!(
            "{}<IsTruncated>{flag}</IsTruncated>",
            entry("in/key")
        ));
        let page = document::page(xml.as_bytes(), "in/", "", 3).unwrap();
        assert_eq!(page.next.is_some(), more);
    }
    for field in [
        "<IsTruncated>yes</IsTruncated>",
        "<IsTruncated/>",
        "<IsTruncated><value>true</value></IsTruncated>",
        "<EncodingType><name>url</name></EncodingType>",
        "<EncodingType>base64</EncodingType>",
    ] {
        let xml = listing(&format!("{}{field}", entry("in/key")));
        assert!(
            document::page(xml.as_bytes(), "in/", "", 3).is_err(),
            "{field}"
        );
    }
}

#[test]
fn a_page_is_read() {
    let keys = [entry("in/a//b"), entry("in/a+b%2Bc%26"), entry("in/z/")].concat();
    let xml = listing(&format!(
        "{keys}<EncodingType>url</EncodingType><IsTruncated>true</IsTruncated>"
    ));
    let page = document::page(xml.as_bytes(), "in/", "", 3).unwrap();
    let names: Vec<_> = page.entries.iter().map(|e| e.key.as_str()).collect();
    assert_eq!(names, ["a//b", "a b+c&", "z/"]);
    assert_eq!(page.next.as_deref(), Some("z/"));
    let first = &page.entries[0];
    assert_eq!((first.size, first.etag.as_deref()), (7, Some("\"abc\"")));
    assert_eq!(first.modified_ms, Some(1_369_353_600_000));

    // A server that writes its keys as they are.
    let xml = listing(&format!(
        "{}<IsTruncated>false</IsTruncated>",
        entry("in/a+b &amp; %41&#233;")
    ));
    let page = document::page(xml.as_bytes(), "in/", "a", 9).unwrap();
    assert_eq!(page.entries[0].key, "a+b & %41é");
    assert_eq!(page.next, None);
    let none = document::page(listing("<KeyCount>0</KeyCount>").as_bytes(), "in/", "", 9).unwrap();
    assert_eq!((none.entries.len(), none.next), (0, None));
}

#[test]
fn a_page_that_cannot_be_one_is_refused() {
    let key = entry("in/a");
    for (xml, why) in [
        (listing(&entry("other/a")), "a key outside"),
        (listing(&entry("in/b")), "a key outside"),
        (
            listing(&[key.clone(), key.clone(), key.clone()].concat()),
            "more keys than",
        ),
        (listing("<IsTruncated>true</IsTruncated>"), "there is more"),
        (
            listing("<Contents><Size>1</Size></Contents>"),
            "without a key",
        ),
        (
            listing("<Contents><Key>in/a</Key></Contents>"),
            "without a size",
        ),
        (
            listing("<Contents><Key>in/a</Key><Size>-1</Size></Contents>"),
            "a size that is none",
        ),
        (
            listing(&format!(
                "{}<EncodingType>url</EncodingType>",
                entry("in/a%")
            )),
            "does not decode",
        ),
        (
            listing(&key).split_once("<ETag>").unwrap().0.to_owned(),
            "it ends early",
        ),
        (
            "<Error><Code>X</Code></Error>".to_owned(),
            "it is no listing",
        ),
        ("<html><p>".to_owned(), "it ends early"),
        ("<ListBucketResult></Contents>".to_owned(), "it is not XML"),
        (
            "<!DOCTYPE a [<!ENTITY e \"x\">]><ListBucketResult/>".to_owned(),
            "a document type",
        ),
        (listing(&entry("in/a&e;")), "an entity of its own"),
        ("<a>".repeat(9), "too deeply"),
        (String::new(), "it is no listing"),
    ] {
        let said = document::page(xml.as_bytes(), "in/", "a", 2).unwrap_err();
        assert!(said.contains(why), "{xml}: {said}");
    }
}

#[test]
fn an_error_is_read_as_far_as_it_goes() {
    let read = |xml: &str| {
        let read = document::error(xml.as_bytes());
        (read.code, read.message, read.size)
    };
    let whole = "<?xml version=\"1.0\"?>\n<Error><Code>InvalidRange</Code><Message>not &lt;there&gt;\
                 </Message><ActualObjectSize>10</ActualObjectSize></Error>";
    let code = "InvalidRange".to_owned();
    assert_eq!(
        read(whole),
        (code.clone(), "not <there>".to_owned(), Some(10))
    );
    assert_eq!(read(&whole[..70]), (code, String::new(), None));
    assert_eq!(read("<html>no</html>"), Default::default());
    assert_eq!(read(""), Default::default());
}

// ---- a server that says what a test needs

/// What it does with one request.
enum Reply {
    /// Sends this and goes on.
    Send(Vec<u8>),
    /// Sends this and closes.
    Last(Vec<u8>),
    /// Reads, and never answers.
    Stall,
}

fn send(text: impl Into<Vec<u8>>) -> Reply {
    Reply::Send(text.into())
}

fn whole(status: &str, headers: &str, body: &[u8]) -> Reply {
    let mut out = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\n{headers}\r\n",
        body.len()
    )
    .into_bytes();
    out.extend_from_slice(body);
    Reply::Send(out)
}

fn refused(status: &str, code: &str) -> Reply {
    let body = format!("<Error><Code>{code}</Code><Message>of {SECRET} and KEY</Message></Error>");
    whole(status, "", body.as_bytes())
}

async fn answer(
    mut socket: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    replies: Arc<Mutex<VecDeque<Reply>>>,
    heard: Arc<Mutex<Vec<String>>>,
) {
    let mut raw = Vec::new();
    loop {
        let (head, len) = loop {
            let text = String::from_utf8_lossy(&raw).into_owned();
            if let Some((head, _)) = text.split_once("\r\n\r\n") {
                let len = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length: "));
                let len: usize = len.map_or(0, |l| l.parse().unwrap());
                if raw.len() >= head.len() + 4 + len {
                    break (head.to_owned(), len);
                }
            }
            if socket.read_buf(&mut raw).await.unwrap_or(0) == 0 {
                return;
            }
        };
        raw.drain(..head.len() + 4 + len);
        heard.lock().unwrap().push(head);
        let reply = replies.lock().unwrap().pop_front();
        match reply.expect("another request than the test has") {
            // It may be gone, with what it was sent.
            Reply::Send(bytes) => drop(socket.write_all(&bytes).await),
            Reply::Last(bytes) => return drop(socket.write_all(&bytes).await),
            Reply::Stall => std::future::pending().await,
        }
    }
}

struct Server {
    addr: SocketAddr,
    accepted: Arc<std::sync::atomic::AtomicUsize>,
    asked: Arc<Mutex<Vec<String>>>,
}

impl Server {
    async fn with(replies: Vec<Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let asked = Arc::<Mutex<Vec<String>>>::default();
        let heard = Arc::clone(&asked);
        let accepted = Arc::<std::sync::atomic::AtomicUsize>::default();
        let count = Arc::clone(&accepted);
        let replies = Arc::new(Mutex::new(VecDeque::from(replies)));
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tokio::spawn(answer(socket, Arc::clone(&replies), Arc::clone(&heard)));
            }
        });
        Self {
            addr,
            asked,
            accepted,
        }
    }

    async fn connect(&self) -> Connection {
        let url = format!("s3+http://KEY:{SECRET}@{}/bkt/in?region=r", self.addr);
        open(&url, self.addr).await.unwrap()
    }

    fn asked(&self) -> Vec<String> {
        self.asked.lock().unwrap().clone()
    }
}

async fn open(url: &str, allowed: SocketAddr) -> Result<Connection, ConnectFailure> {
    let policy = ConnectPolicy::allowing(vec![allowed.to_string().parse().unwrap()]);
    let target = Arc::new(Target::parse("b", url).unwrap());
    Connection::open(target, &policy, soon(5_000)).await
}

fn soon(ms: u64) -> Instant {
    Instant::now() + Duration::from_millis(ms)
}

fn now() -> u64 {
    UNIX_EPOCH.elapsed().unwrap().as_secs()
}

macro_rules! call {
    ($ms:expr) => {
        Call {
            deadline: soon($ms),
            log: None,
            now: now(),
        }
    };
    () => {
        call!(5_000)
    };
}

fn budget() -> super::Reservation {
    super::reserve(&ConnectPolicy::default(), 0).unwrap()
}

impl Connection {
    async fn get(
        &mut self,
        key: &str,
        range: Option<(u64, u64)>,
        call: Call<'_>,
    ) -> Result<Option<(super::Info, Bytes)>, Error> {
        let mut held = budget();
        self.get_bounded(key, range, call, 16 << 20, &mut held)
            .await
    }
}

fn unavailable(why: &str) -> Error {
    Error::Connect(Failure::Unavailable(why.into()))
}

fn unknown(why: &str) -> Error {
    Error::Connect(Failure::Unknown(why.into()))
}

fn bucket(e: Error) -> (u16, String, String) {
    match e {
        Error::Bucket { status, code, text } => (status, code, text),
        other => panic!("{other:?}"),
    }
}

const BROKE: &str = "the connection broke before the answer";

#[tokio::test]
async fn a_request_goes_out_as_it_was_signed() {
    let found = "ETag: \"e\"\r\nContent-Type: text/plain\r\nLast-Modified: Fri, 24 May 2013 00:00:00 GMT\r\n";
    let server = Server::with(vec![
        whole("200 OK", found, b"tea"),
        whole("200 OK", "ETag: \"f\"\r\n", b""),
        whole("204 No Content", "", b""),
        send(format!(
            "HTTP/1.1 200 OK\r\nContent-Length: 99\r\n{found}\r\n"
        )),
        whole("200 OK", "", listing("").as_bytes()),
    ])
    .await;
    let mut c = server.connect().await;
    let (info, body) = c.get("/a//b?c#d", None, call!()).await.unwrap().unwrap();
    assert_eq!((&body[..], info.size), (&b"tea"[..], 3));
    assert_eq!(info.etag.as_deref(), Some("\"e\""));
    assert_eq!(info.content_type.as_deref(), Some("text/plain"));
    assert_eq!(info.modified_ms, Some(1_369_353_600_000));
    let put = c.put("x", "tea".into(), "a/b", Condition::Absent, call!());
    assert_eq!(put.await.unwrap().as_deref(), Some("\"f\""));
    c.delete("x", call!()).await.unwrap();
    let head = c.head("x", call!()).await.unwrap().unwrap();
    assert_eq!(head.size, 99, "it has a length and no body");
    let page = c
        .list("p/", Some("p/a b"), 7, call!(), &mut budget())
        .await
        .unwrap();
    assert!(page.entries.is_empty() && c.reusable());

    let asked = server.asked();
    let first: Vec<_> = asked.iter().map(|a| a.lines().next().unwrap()).collect();
    assert_eq!(
        first,
        [
            "GET /bkt/in//a//b%3Fc%23d HTTP/1.1",
            "PUT /bkt/in/x HTTP/1.1",
            "DELETE /bkt/in/x HTTP/1.1",
            "HEAD /bkt/in/x HTTP/1.1",
            "GET /bkt?encoding-type=url&list-type=2&max-keys=7&prefix=in%2Fp%2F&\
             start-after=in%2Fp%2Fa%20b HTTP/1.1",
        ]
    );
    let put = &asked[1];
    assert!(
        put.contains(&format!("\r\nhost: {}\r\n", server.addr)),
        "with its port: {put}"
    );
    assert!(
        put.contains(
            "SignedHeaders=content-type;host;if-none-match;x-amz-content-sha256;x-amz-date"
        )
    );
    assert!(put.contains("\r\ncontent-length: 3") && put.contains("\r\nif-none-match: *"));
    assert!(!put.contains(SECRET));
}

/// In a bucket addressed by its host, a key that begins with a slash makes a path that begins
/// with two: not a host.
#[tokio::test]
async fn a_key_that_begins_with_a_slash() {
    let server = Server::with(vec![whole("200 OK", "", b"")]).await;
    let url = format!(
        "s3+http://K:s@s3.test:{}/bkt?region=r&style=host",
        server.addr.port()
    );
    let to = server.addr;
    let policy = ConnectPolicy::allowing(vec![to.to_string().parse().unwrap()]).resolving_with(
        move |name, _| {
            assert_eq!(name, "bkt.s3.test");
            Ok(vec![to])
        },
    );
    let target = Arc::new(Target::parse("b", &url).unwrap());
    let mut c = Connection::open(target, &policy, soon(5_000))
        .await
        .unwrap();
    c.get("/evil.example/x", None, call!())
        .await
        .unwrap()
        .unwrap();
    let asked = server.asked().remove(0);
    assert!(
        asked.starts_with("GET //evil.example/x HTTP/1.1\r\n"),
        "{asked}"
    );
    assert!(
        asked.contains(&format!("\r\nhost: bkt.s3.test:{}", to.port())),
        "{asked}"
    );
}

#[tokio::test]
async fn an_address_that_was_not_opened_is_not_connected_to() {
    let server = Server::with(vec![]).await;
    let elsewhere = "10.9.8.7:1".parse().unwrap();
    let url = format!("s3+http://K:s@{}/bkt?region=r", server.addr);
    let said = open(&url, elsewhere).await.err().unwrap();
    assert!(matches!(said, ConnectFailure::Refused), "{said:?}");
    let metadata = "s3+http://K:s@169.254.169.254/bkt?region=r";
    assert!(matches!(
        open(metadata, elsewhere).await.err(),
        Some(ConnectFailure::Refused)
    ));
    assert!(server.asked().is_empty());
}

#[tokio::test]
async fn tls_is_verified_against_the_urls_host_and_the_trusted_roots() {
    use rustls::pki_types::pem::PemObject as _;
    let fixture = |name: &str| {
        let tls = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/support/tls");
        tls.join(name)
    };
    let certs = rustls::pki_types::CertificateDer::pem_file_iter(fixture("localhost.pem"));
    let certs = certs.unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    let key = rustls::pki_types::PrivateKeyDer::from_pem_file(fixture("localhost.key")).unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let to = listener.local_addr().unwrap();
    let asked = Arc::<Mutex<Vec<String>>>::default();
    let heard = Arc::clone(&asked);
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let Ok(socket) = acceptor.accept(socket).await else {
                continue;
            };
            let replies = Mutex::new(VecDeque::from([whole("200 OK", "", b"tea")]));
            answer(socket, Arc::new(replies), Arc::clone(&heard)).await;
        }
    });
    let ca = crate::egress::read_ca_file(&fixture("ca.pem")).unwrap();
    let connect = async |host: &str, trusted: bool| {
        let mut policy = ConnectPolicy::allowing(vec![to.to_string().parse().unwrap()])
            .resolving_with(move |_, _| Ok(vec![to]));
        if trusted {
            policy = policy.trusting(ca.clone());
        }
        let url = format!("s3://KEY:{SECRET}@{host}:{}/bkt?region=r", to.port());
        let target = Arc::new(Target::parse("b", &url).unwrap());
        Connection::open(target, &policy, soon(5_000)).await
    };
    for (host, trusted) in [("elsewhere.test", true), ("localhost", false)] {
        let said = connect(host, trusted).await.err();
        assert!(
            matches!(said, Some(ConnectFailure::Tls)),
            "{host}: {said:?}"
        );
    }
    assert!(
        asked.lock().unwrap().is_empty(),
        "no signature went to them"
    );
    let mut c = connect("localhost", true).await.unwrap();
    let (_, body) = c.get("a", None, call!()).await.unwrap().unwrap();
    assert_eq!(&body[..], b"tea");
}

#[tokio::test]
async fn what_is_not_there_is_none() {
    let bare = || whole("404 Not Found", "", b"");
    let server = Server::with(vec![
        send("HTTP/1.1 404 Not Found\r\nContent-Length: 200\r\n\r\n"),
        refused("404 Not Found", "NoSuchKey"),
        bare(),
        refused("404 Not Found", "NoSuchKey"),
        bare(),
        refused("404 Not Found", "NoSuchBucket"),
        refused("404 Not Found", "NoSuchBucket"),
    ])
    .await;
    let mut c = server.connect().await;
    assert_eq!(c.head("a", call!()).await, Ok(None));
    assert_eq!(c.get("a", None, call!()).await, Ok(None));
    assert_eq!(c.get("a", None, call!()).await, Ok(None));
    assert_eq!(c.delete("a", call!()).await, Ok(()));
    assert_eq!(c.delete("a", call!()).await, Ok(()));
    // No key is there where no bucket is, and that is another matter.
    let said = bucket(c.get("a", None, call!()).await.unwrap_err());
    assert_eq!((said.0, said.1.as_str()), (404, "NoSuchBucket"));
    let said = bucket(c.delete("a", call!()).await.unwrap_err());
    assert_eq!(said.1, "NoSuchBucket");
}

#[tokio::test]
async fn a_416_requires_eof_and_carries_only_the_object_size() {
    let status = "416 Range Not Satisfiable";
    let range = "Content-Range: bytes */10\r\n";
    let size = b"<Error><ActualObjectSize>10</ActualObjectSize></Error>";
    let server = Server::with(vec![
        whole(status, range, b""),
        whole(status, "", size),
        whole(status, range, b"<Error><ActualObjectSize>12</ActualObjectSize></Error>"),
        whole(status, "Content-Type: application/xml\r\nETag: error\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n", size),
    ]).await;
    let mut c = server.connect().await;
    for from in [2, 2, 10] {
        let said = bucket(c.get("a", Some((from, 3)), call!()).await.unwrap_err());
        assert_eq!(said.1, "UnexpectedAnswer");
    }
    let (info, body) = c.get("a", Some((10, 3)), call!()).await.unwrap().unwrap();
    assert!(body.is_empty());
    assert_eq!(info.size, 10);
    assert_eq!(
        (info.content_type, info.etag, info.modified_ms),
        (None, None, None)
    );
}

#[tokio::test]
async fn a_range_is_what_was_asked_for() {
    let part = |range: &str, body: &[u8]| {
        whole(
            "206 Partial Content",
            &format!("Content-Range: bytes {range}\r\n"),
            body,
        )
    };
    let server = Server::with(vec![
        part("2-4/10", b"234"),
        part("8-9/10", b"89"),
        whole(
            "416 Range Not Satisfiable",
            "Content-Range: bytes */10\r\n",
            b"<Error/>",
        ),
        whole(
            "416 Range Not Satisfiable",
            "",
            b"<Error><ActualObjectSize>10</ActualObjectSize></Error>",
        ),
        // A server that does not know ranges.
        whole("200 OK", "", b"0123456789"),
        whole("200 OK", "", b"0123456789"),
        // Ones that answer something else.
        part("0-2/10", b"012"),
        part("2-3/10", b"23"),
        whole("206 Partial Content", "", b"234"),
        part("2-4/18446744073709551615", b"23"),
        whole("204 No Content", "", b""),
        part("2-6/10", b"23456"),
    ])
    .await;
    let mut c = server.connect().await;
    for (from, len, want) in [
        (2, 3, "234"),
        (8, 5, "89"),
        (10, 5, ""),
        (11, 5, ""),
        (2, 10, "23456789"),
        (12, 10, ""),
    ] {
        let got = c
            .get("a", Some((from, len)), call!())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (&got.1[..], got.0.size),
            (want.as_bytes(), 10),
            "{from} {len}"
        );
    }
    for _ in 0..5 {
        let said = bucket(c.get("a", Some((2, 3)), call!()).await.unwrap_err());
        assert_eq!(said.1, "UnexpectedAnswer", "{}", said.2);
    }
    assert_eq!(
        c.get("a", Some((2, 3)), call!()).await,
        Err(Error::Connect(Failure::TooLarge))
    );
    assert!(!c.reusable());
    let asked = server.asked();
    assert!(
        asked[0].contains("\r\nrange: bytes=2-4\r\n") && asked[0].contains(";range;"),
        "{}",
        asked[0]
    );
    // Nothing of these is asked.
    for range in [(0, 0), (u64::MAX, 2)] {
        assert!(matches!(
            c.get("a", Some(range), call!()).await,
            Err(Error::Connect(Failure::NotAllowed(_)))
        ));
    }
    let much = c.get("a", Some((0, 16 * 1024 * 1024 + 1)), call!()).await;
    assert_eq!(much, Err(Error::Connect(Failure::TooLarge)));
    assert_eq!(server.asked().len(), 12);
}

/// Numbers that a server may write and no object has.
#[tokio::test]
async fn a_range_at_the_end_of_all_numbers() {
    let last = u64::MAX - 1;
    let range = format!("Content-Range: bytes {last}-{0}/{0}\r\n", u64::MAX);
    let server = Server::with(vec![whole("206 Partial Content", &range, b"xy")]).await;
    let mut c = server.connect().await;
    let said = c.get("a", Some((last, 2)), call!()).await;
    assert_eq!(bucket(said.unwrap_err()).1, "UnexpectedAnswer");
}

#[tokio::test]
async fn a_condition_that_does_not_hold() {
    let server = Server::with(vec![
        refused("412 Precondition Failed", "PreconditionFailed"),
        refused("404 Not Found", "NoSuchKey"),
        refused("409 Conflict", "ConditionalRequestConflict"),
        refused("409 Conflict", "BucketNotEmpty"),
        refused("501 Not Implemented", "NotImplemented"),
        // A server that does not know the condition and does not say so writes. Nobody can see
        // it from here.
        whole("200 OK", "", b""),
    ])
    .await;
    let mut c = server.connect().await;
    let absent = Condition::Absent;
    let mut put = async |condition| c.put("a", "t".into(), "a/b", condition, call!()).await;
    assert_eq!(put(absent).await, Err(Error::Conflict));
    assert_eq!(put(Condition::Etag("\"e\"")).await, Err(Error::Conflict));
    let under_way = unavailable("another write of this key was under way");
    assert_eq!(put(absent).await, Err(under_way));
    assert_eq!(bucket(put(absent).await.unwrap_err()).1, "BucketNotEmpty");
    assert_eq!(bucket(put(absent).await.unwrap_err()).1, "NotImplemented");
    assert_eq!(put(absent).await, Ok(None));
    assert!(server.asked()[1].contains("\r\nif-match: \"e\"\r\n"));
    // One that is no header is not sent.
    let split = put(Condition::Etag("\"e\"\r\nx-amz-acl: public-read")).await;
    assert!(
        matches!(split, Err(Error::Connect(Failure::NotAllowed(_)))),
        "{split:?}"
    );
    assert_eq!(server.asked().len(), 6);

    let server = Server::with(vec![send(
        "HTTP/1.1 412 Precondition Failed\r\nContent-Length: 2\r\n\r\nx",
    )])
    .await;
    let mut c = server.connect().await;
    assert_eq!(
        c.put("a", "t".into(), "a/b", absent, call!(300)).await,
        Err(Error::Conflict)
    );
    assert!(!c.reusable());
}

#[tokio::test]
async fn a_refusal_has_its_code_and_none_of_the_credentials() {
    let server = Server::with(vec![
        refused("403 Forbidden", "AccessDenied"),
        refused("400 Bad Request", "not a word <b>"),
        whole("403 Forbidden", "", b"<html>hello</html>"),
        whole(
            "301 Moved Permanently",
            "Location: http://169.254.169.254/\r\n",
            b"",
        ),
        whole(
            "307 Temporary Redirect",
            "Location: http://169.254.169.254/\r\n",
            b"",
        ),
        whole(
            "206 Partial Content",
            "Content-Range: bytes 0-0/9\r\n",
            b"x",
        ),
    ])
    .await;
    let mut c = server.connect().await;
    let mut said = async || bucket(c.get("a", None, call!()).await.unwrap_err());
    let (status, code, text) = said().await;
    assert_eq!((status, code.as_str()), (403, "AccessDenied"));
    assert_eq!(text, "of [redacted] and [redacted]");
    assert_eq!(said().await.1, "Status400");
    assert_eq!(said().await.1, "Status403");
    assert_eq!(said().await.1, "WrongRegionOrEndpoint");
    assert_eq!(said().await.1, "WrongRegionOrEndpoint");
    assert_eq!(
        said().await.1,
        "UnexpectedAnswer",
        "a part that nobody asked for"
    );
    assert_eq!(
        server.asked().len(),
        6,
        "no redirect is followed, and nothing sent again"
    );
}

#[tokio::test]
async fn a_write_whose_outcome_is_not_known_says_so() {
    let half = b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nhalf";
    for (reply, write, read) in [
        (Reply::Last(Vec::new()), Some(BROKE), BROKE),
        // The bucket has said that it is written: only the rest is missing.
        (Reply::Last(half.to_vec()), None, BROKE),
        (Reply::Last(b"HTTP/1.1 2".to_vec()), Some(BROKE), BROKE),
        (
            refused("500 Internal Server Error", "InternalError"),
            Some("the bucket answered 500"),
            "the bucket answered 500",
        ),
        (
            refused("503 Service Unavailable", "ServiceUnavailable"),
            Some("the bucket answered 503"),
            "the bucket answered 503",
        ),
    ] {
        let again = match &reply {
            Reply::Last(bytes) => Reply::Last(bytes.clone()),
            Reply::Send(bytes) => Reply::Send(bytes.clone()),
            Reply::Stall => Reply::Stall,
        };
        let server = Server::with(vec![reply, again]).await;
        let mut c = server.connect().await;
        let put = c.put("a", "t".into(), "a/b", Condition::Any, call!()).await;
        assert_eq!(put, write.map_or(Ok(None), |why| Err(unknown(why))));
        let mut c = server.connect().await;
        assert_eq!(c.get("a", None, call!()).await, Err(unavailable(read)));
        assert_eq!(server.asked().len(), 2, "each went out once");
    }
}

#[tokio::test]
async fn a_bucket_that_asks_for_fewer_requests_did_nothing() {
    let server = Server::with(vec![
        refused("503 Slow Down", "SlowDown"),
        whole("429 Too Many Requests", "", b""),
    ])
    .await;
    let mut c = server.connect().await;
    for _ in 0..2 {
        let put = c.put("a", "t".into(), "a/b", Condition::Any, call!()).await;
        assert_eq!(put, Err(unavailable("the bucket asks for fewer requests")));
    }
}

#[tokio::test]
async fn s3_write_status_survives_an_unfinished_body() {
    let reply = || send("HTTP/1.1 200 OK\r\nETag: e\r\nContent-Length: 9\r\n\r\nx");
    let server = Server::with(vec![reply(), reply()]).await;
    let mut c = server.connect().await;
    assert_eq!(
        c.put("a", "t".into(), "a/b", Condition::Any, call!(300))
            .await,
        Ok(Some("e".into()))
    );
    assert!(!c.reusable());
    let mut c = server.connect().await;
    assert_eq!(c.delete("a", call!(300)).await, Ok(()));
    assert!(!c.reusable());
}

/// What is written is written, whatever the server says beside it.
#[tokio::test]
async fn a_write_that_is_answered_with_a_long_text_succeeded() {
    let long = vec![b'x'; 100 * 1024];
    let mut chunks =
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nETag: \"e\"\r\n\r\n19000\r\n".to_vec();
    chunks.extend_from_slice(&long);
    chunks.extend_from_slice(b"\r\n");
    let server = Server::with(vec![
        whole("200 OK", "ETag: \"e\"\r\n", &long),
        Reply::Send(chunks),
        whole("200 OK", "", &long),
    ])
    .await;
    for _ in 0..2 {
        let mut c = server.connect().await;
        let put = c.put("a", "t".into(), "a/b", Condition::Any, call!()).await;
        assert_eq!(put.unwrap().as_deref(), Some("\"e\""));
        assert!(!c.reusable());
    }
    assert_eq!(server.connect().await.delete("a", call!()).await, Ok(()));
}

#[tokio::test]
async fn a_server_that_closes_each_connection() {
    let bare = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: Close\r\n\r\n";
    let old = "HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\r\n";
    let server = Server::with(vec![send(bare), send(old)]).await;
    for _ in 0..2 {
        let mut c = server.connect().await;
        assert!(c.reusable());
        c.get("a", None, call!()).await.unwrap().unwrap();
        assert!(!c.reusable(), "known at once, not when it is tried");
    }
}

#[tokio::test]
async fn a_deadline_is_kept() {
    let server = Server::with(vec![Reply::Stall]).await;
    let mut c = server.connect().await;
    let put = c
        .put("a", "t".into(), "a/b", Condition::Any, call!(100))
        .await;
    assert_eq!(put, Err(unknown("the deadline passed before the answer")));
    assert!(!c.reusable());
    // One that is over before anything is sent.
    let server = Server::with(vec![]).await;
    let mut c = server.connect().await;
    let put = c
        .put("a", "t".into(), "a/b", Condition::Any, call!(0))
        .await;
    assert_eq!(put, Err(unavailable("the request was not sent")));
    assert!(server.asked().is_empty());
}

/// A kept connection that the server has closed meanwhile: hyper's pool would send the
/// request again on a new one. Here it is not sent, or not known.
#[tokio::test]
async fn a_connection_that_was_closed_meanwhile() {
    let ok = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec();
    for wait in [true, false] {
        let server = Server::with(vec![Reply::Last(ok.clone())]).await;
        let mut c = server.connect().await;
        let mut put = async || c.put("a", "t".into(), "a/b", Condition::Any, call!()).await;
        assert_eq!(put().await, Ok(None));
        if wait {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let second = put().await;
        if wait {
            assert_eq!(second, Err(unavailable("the request was not sent")));
        } else {
            assert!(second.is_err(), "{second:?}");
        }
        assert!(!c.reusable());
        assert_eq!(server.asked().len(), 1);
    }
}

#[tokio::test]
async fn an_answer_is_read_under_its_cap_whatever_it_claims() {
    const MIB: usize = 1024 * 1024;
    let claims = |n: usize| format!("HTTP/1.1 200 OK\r\nContent-Length: {n}\r\n\r\n");
    let chunk = {
        let mut chunk = format!("{MIB:x}\r\n").into_bytes();
        chunk.resize(chunk.len() + MIB, b'x');
        chunk.extend_from_slice(b"\r\n");
        chunk
    };
    let mut chunks = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
    for _ in 0..16 {
        chunks.extend_from_slice(&chunk);
    }
    let mut more = chunks.clone();
    chunks.extend_from_slice(b"0\r\n\r\n");
    more.extend_from_slice(b"1\r\nx\r\n");
    let limit = Err(Error::Connect(Failure::TooLarge));

    // Refused by its claim, before a byte of it.
    let server = Server::with(vec![send(claims(16 * MIB + 1)), send(claims(1 << 60))]).await;
    for _ in 0..2 {
        assert_eq!(server.connect().await.get("a", None, call!()).await, limit);
    }
    let server = Server::with(vec![Reply::Send(chunks), Reply::Send(more)]).await;
    let got = server.connect().await.get("a", None, call!(20_000)).await;
    assert_eq!(got.unwrap().unwrap().1.len(), 16 * MIB, "all of 16 MiB");
    let mut c = server.connect().await;
    assert_eq!(c.get("a", None, call!(20_000)).await, limit);
    assert!(!c.reusable());
    // An error's text is cut where it is long.
    let mut long = b"HTTP/1.1 403 Forbidden\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
    long.extend_from_slice(b"29\r\n<Error><Code>AccessDenied</Code><Message>\r\n");
    long.extend_from_slice(&chunk);
    let server = Server::with(vec![Reply::Send(long)]).await;
    let mut c = server.connect().await;
    let said = bucket(c.get("a", None, call!()).await.unwrap_err());
    assert_eq!(said.0, 403);
    assert!(!c.reusable(), "the rest of it is still to come");
    // A body of ours, too.
    let much = Bytes::from(vec![0; 16 * MIB + 1]);
    let put = c.put("a", much, "a/b", Condition::Any, call!()).await;
    assert_eq!(put, Err(Error::Connect(Failure::TooLarge)));
}

#[tokio::test]
async fn a_listing_that_is_not_the_one_asked_for() {
    let page = |inner: String| whole("200 OK", "", listing(&inner).as_bytes());
    let server = Server::with(vec![
        page(entry("in/a")),
        page(entry("other/a")),
        whole("200 OK", "", b"<html/>"),
        refused("403 Forbidden", "AccessDenied"),
    ])
    .await;
    let mut c = server.connect().await;
    // It begins again where it was to go on: a server without `start-after`.
    for want in [
        "UnexpectedAnswer",
        "UnexpectedAnswer",
        "UnexpectedAnswer",
        "AccessDenied",
    ] {
        let said = c.list("", Some("a"), 9, call!(), &mut budget()).await;
        assert_eq!(bucket(said.unwrap_err()).1, want);
    }
    for limit in [0, 1_001] {
        assert!(matches!(
            c.list("", None, limit, call!(), &mut budget()).await,
            Err(Error::Connect(Failure::NotAllowed(_)))
        ));
    }
}

// ---- an S3 server

/// Everything once, with every key of the vectors, on the server that
/// `WASMKEEP_TEST_S3_BUCKET` and the `AWS_*` variables name.
#[tokio::test]
async fn s3_a_bucket_does_as_the_client_says() {
    let Some(name) = skips::var("WASMKEEP_TEST_S3_BUCKET") else {
        return;
    };
    let var = |name: &str| std::env::var(name).unwrap_or_default();
    let endpoint = var("AWS_ENDPOINT");
    let (scheme, place) = endpoint.split_once("://").unwrap();
    let scheme = if scheme == "http" { "s3+http" } else { "s3" };
    let own = format!("connector-{}", UNIX_EPOCH.elapsed().unwrap().as_nanos());
    let url = format!(
        "{scheme}://{}:{}@{}/{name}/{own}/in?region={}",
        var("AWS_ACCESS_KEY_ID"),
        var("AWS_SECRET_ACCESS_KEY"),
        place.trim_end_matches('/'),
        var("AWS_REGION")
    );
    let target = Arc::new(Target::parse("b", &url).unwrap());
    let near = ["127.0.0.0/8".parse().unwrap(), "::1".parse().unwrap()];
    let policy = ConnectPolicy::allowing(near.to_vec());
    binding::against_bucket(policy.clone(), &url).await;
    let connect = async || {
        let c = Connection::open(Arc::clone(&target), &policy, soon(20_000)).await;
        c.unwrap()
    };
    let mut kept = connect().await;
    // As a pool does: another one where the server closes each.
    macro_rules! c {
        () => {{
            if !kept.reusable() {
                kept = connect().await;
            }
            &mut kept
        }};
    }

    let keys: Vec<String> = include_str!("key-vectors.txt")
        .lines()
        .filter(|line| line.starts_with('"') && !line.contains("  refused"))
        .map(|line| serde_json::from_str(line.rsplit_once("  ").unwrap().0).unwrap())
        .collect();
    let mut keys = keys;
    let mut missing = Vec::new();
    for key in &keys {
        let put = c!().put(
            key,
            key.clone().into(),
            "text/x-key",
            Condition::Absent,
            call!(20_000),
        );
        if let Err(e) = put.await {
            missing.push(format!("{key:?}: {e:?}"));
            continue;
        }
        let (info, body) = c!().get(key, None, call!(20_000)).await.unwrap().unwrap();
        assert_eq!(body, key.as_bytes(), "{key:?}");
        assert_eq!(info.content_type.as_deref(), Some("text/x-key"));
        let head = c!().head(key, call!(20_000)).await.unwrap().unwrap();
        assert_eq!((head.size, &head.etag), (info.size, &info.etag), "{key:?}");
        assert!(head.modified_ms.is_some());
    }
    // moto finds no route for a key with a line break; a real bucket is asked, and says.
    println!("not taken: {missing:?}");
    assert!(
        missing.len() <= 1 && missing.iter().all(|m| m.contains("\\n")),
        "{missing:?}"
    );
    if !missing.is_empty() {
        keys.retain(|key| !key.contains('\n'));
    }

    // The listing has each, in the order of its bytes, page by page. `a+b` and `a b` are two:
    // where a server leaves a plus as it is, one would be taken for the other, and a delete of
    // what was listed would hit the wrong one.
    let (mut listed, mut after) = (Vec::new(), None::<String>);
    loop {
        let page = c!()
            .list("", after.as_deref(), 5, call!(20_000), &mut budget())
            .await
            .unwrap();
        listed.extend(page.entries.into_iter().map(|e| (e.key, e.size)));
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    let mut want: Vec<_> = keys.iter().map(|k| (k.clone(), k.len() as u64)).collect();
    want.sort();
    assert_eq!(listed, want);
    let some = c!()
        .list("a", None, 1_000, call!(20_000), &mut budget())
        .await
        .unwrap();
    assert_eq!(
        some.entries.len(),
        keys.iter().filter(|k| k.starts_with('a')).count()
    );

    // Conditions.
    let etag = c!()
        .head("a.txt", call!(20_000))
        .await
        .unwrap()
        .unwrap()
        .etag
        .unwrap();
    let mut put = async |body: &str, condition| {
        let body = Bytes::from(body.to_owned());
        c!().put("a.txt", body, "text/plain", condition, call!(20_000))
            .await
    };
    assert_eq!(put("x", Condition::Absent).await, Err(Error::Conflict));
    assert_eq!(
        put("x", Condition::Etag("\"0123\"")).await,
        Err(Error::Conflict)
    );
    put("0123456789", Condition::Etag(&etag)).await.unwrap();

    // Ranges.
    for (from, len, part) in [(0, 3, "012"), (8, 9, "89"), (10, 1, "")] {
        let got = c!()
            .get("a.txt", Some((from, len)), call!(20_000))
            .await
            .unwrap()
            .unwrap();
        assert_eq!((&got.1[..], got.0.size), (part.as_bytes(), 10));
    }

    // Links, as a browser uses them. What a server holds of them is said, not asserted:
    // it is what a binding has to state.
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let link = Link::Download {
        content_type: Some("text/x-other"),
        content_disposition: Some("attachment; filename=\"tea & milk.txt\""),
    };
    let url = sign::presigned(&target, &Moment::at(now()), "a+b c", &link, 60).unwrap();
    let got = http.get(url).send().await.unwrap();
    assert_eq!(got.status(), 200);
    assert_eq!(got.headers()["content-type"], "text/x-other");
    assert_eq!(
        got.headers()["content-disposition"],
        "attachment; filename=\"tea & milk.txt\""
    );
    assert_eq!(got.text().await.unwrap(), "a+b c");
    let link = Link::Upload {
        size: 3,
        content_type: "text/plain",
    };
    let url = sign::presigned(&target, &Moment::at(now()), "up", &link, 60).unwrap();
    for (body, content_type) in [
        ("tea", "text/plain"),
        ("four", "text/plain"),
        ("tea", "text/html"),
    ] {
        let sent = http
            .put(&url)
            .header("content-type", content_type)
            .body(body)
            .send();
        let status = sent.await.unwrap().status();
        println!("an upload link for 3 bytes of text/plain, {body:?} as {content_type}: {status}");
        assert!(status == 200 || (body, content_type) != ("tea", "text/plain"));
    }

    for key in keys.iter().map(String::as_str).chain(["up", "never there"]) {
        c!().delete(key, call!(20_000)).await.unwrap();
    }
    assert_eq!(c!().get("a.txt", None, call!(20_000)).await, Ok(None));
    assert_eq!(
        c!().list("", None, 9, call!(20_000), &mut budget())
            .await
            .unwrap()
            .entries,
        []
    );
    // `encode` writes a query as a path, but for the slash.
    assert_eq!(encode("a/b", false), "a%2Fb");
}

// The bucket check and the binding.
mod binding {
    use super::*;
    use crate::connect::s3::{self, Call as Request, guard, wit};
    use crate::connect::{AppConnectors, pool};
    use object_store::{ObjectStoreExt as _, path::Path};
    use std::collections::{BTreeMap, BTreeSet};

    fn binding() -> crate::apps::Connection {
        crate::apps::Connection {
            kind: "s3".into(),
            pool: 2,
            max_rows: 1000,
            max_bytes: 16 << 20,
            classes: BTreeSet::from(["albums".into(), "_front".into()]),
            read_only: false,
            mode: None,
            pooler: None,
            transaction_timeout_ms: None,
            signed_size: true,
            conditional_writes: true,
            pool_total: None,
            allow_connection: vec![],
        }
    }

    fn cluster() -> Arc<s3::ClusterBucket> {
        Arc::new(s3::ClusterBucket {
            identity: Some(("ours".into(), "https://objects.example".into())),
            store: Arc::new(object_store::memory::InMemory::new()),
            prefix: "prod".into(),
        })
    }

    fn app(policy: ConnectPolicy, url: &str) -> AppConnectors {
        let app = AppConnectors::new(Arc::from("photos"), policy, BTreeMap::new());
        app.set_bindings(BTreeMap::from([("photos".into(), binding())]));
        rotate(&app, url);
        app
    }

    fn rotate(app: &AppConnectors, url: &str) {
        app.set_sealed(BTreeMap::from([("photos".into(), url.into())]));
    }

    async fn run(
        app: &AppConnectors,
        class: &str,
        request: Request,
    ) -> Result<s3::Answer, Failure> {
        match app
            .call(class, soon(5_000), "photos", pool::Work::S3(request), None)
            .await?
        {
            pool::Answer::S3(a) => Ok(a),
            _ => panic!("expected a bucket answer"),
        }
    }

    fn download() -> Request {
        Request::Download(
            "key".into(),
            wit::DownloadOptions {
                seconds: None,
                content_type: None,
                content_disposition: None,
                timeout_ms: None,
            },
        )
    }

    fn upload() -> Request {
        Request::Upload(
            "key".into(),
            wit::UploadOptions {
                size: 3,
                content_type: "image/jpeg".into(),
                seconds: None,
                timeout_ms: None,
            },
        )
    }

    fn put(len: usize, absent: bool, etag: Option<&str>) -> Request {
        Request::Put(
            "key".into(),
            vec![1; len].into(),
            wit::PutOptions {
                content_type: None,
                if_absent: absent,
                if_match: etag.map(str::to_owned),
                timeout_ms: None,
            },
        )
    }

    #[test]
    fn local_limits_and_provider_promises() {
        let policy = ConnectPolicy::default();
        let shared = ConnectPolicy::default().sharing(&policy);
        let mut config = binding();
        let full = put(16 << 20, false, None);
        full.check().unwrap();
        assert_eq!(
            put((16 << 20) + 1, false, None).check(),
            Err(Failure::TooLarge)
        );
        assert_eq!(
            Request::Head("x".repeat(16385)).check(),
            Err(Failure::TooLarge)
        );
        let held = s3::reserve(&shared, 240 << 20).unwrap();
        full.admit(&config).unwrap();
        let last = s3::reserve(&policy, 16 << 20).unwrap();
        assert!(matches!(s3::reserve(&shared, 1), Err(Error::Busy)));
        drop((held, last));
        assert_eq!(policy.bodies.available_permits(), 256 << 20);
        config.conditional_writes = false;
        config.signed_size = false;
        for request in [put(1, true, None), put(1, false, Some("\"v\"")), upload()] {
            assert!(matches!(
                request.admit(&config),
                Err(Failure::NotAllowed(_))
            ));
        }
        config.conditional_writes = true;
        for request in [
            put(1, true, Some("\"v\"")),
            put(1, false, Some("*")),
            put(1, false, Some("")),
        ] {
            assert!(matches!(
                request.admit(&config),
                Err(Failure::NotAllowed(_))
            ));
        }
        assert!(!format!("{:?}", s3::Answer::Link(SECRET.into())).contains(SECRET));
    }

    // The same HTTP driver over an in-memory stream. No DNS or listening socket.
    #[derive(Default)]
    struct Script {
        replies: Arc<Mutex<VecDeque<Reply>>>,
        heard: Arc<Mutex<Vec<String>>>,
    }
    impl Script {
        async fn pooled(
            &self,
            policy: &ConnectPolicy,
            max_bytes: u64,
            replies: Vec<Reply>,
        ) -> AppConnectors {
            self.replies.lock().unwrap().extend(replies);
            let target = Arc::new(Target::parse("photos", URL).unwrap());
            let app = app(policy.clone(), URL);
            app.set_bindings(BTreeMap::from([(
                "photos".into(),
                crate::apps::Connection {
                    max_bytes,
                    ..binding()
                },
            )]));
            app.ready_s3("albums", "photos", self.open(&target).await.unwrap())
                .await;
            app
        }

        async fn open(&self, target: &Arc<Target>) -> Result<Connection, ConnectFailure> {
            let (client, server) = tokio::io::duplex(4096);
            tokio::spawn(answer(server, self.replies.clone(), self.heard.clone()));
            Connection::on(target.clone(), client, soon(5000)).await
        }
        async fn check(
            &self,
            ours: &Arc<s3::ClusterBucket>,
            url: &str,
            replies: Vec<Reply>,
        ) -> Result<(), Failure> {
            self.replies.lock().unwrap().extend(replies);
            let mut policy = ConnectPolicy::default();
            policy.cluster_bucket = Some(ours.clone());
            let target = Arc::new(Target::parse("photos", url).unwrap());
            guard::verify(&policy, &target, call!(), || self.open(&target)).await
        }
    }

    const URL: &str = "s3://KEY:password@alias.example/bkt/in?region=r";
    const NAME: &str = "prod/wasmkeep-cluster";
    const FIRST: &str = "WasmKeep cluster bucket v1\n";

    fn missing() -> Reply {
        whole("404 Not Found", "", b"")
    }
    fn denied() -> Reply {
        refused("403 Forbidden", "AccessDenied")
    }
    fn empty() -> Reply {
        whole("200 OK", "", listing("").as_bytes())
    }
    fn marker() -> Reply {
        whole("200 OK", "", format!("{FIRST}another\n").as_bytes())
    }

    fn get(length: Option<u64>) -> Request {
        Request::Get(
            "key".into(),
            wit::GetOptions {
                range: length.map(|length| wit::ByteRange { offset: 0, length }),
                timeout_ms: None,
            },
        )
    }

    #[tokio::test]
    async fn local_range_reserves_only_what_can_arrive() {
        for (length, cap) in [(3, 16 << 20), (8, 3)] {
            let policy = ConnectPolicy::default();
            let _held = s3::reserve(&policy, (256 << 20) - 3).unwrap();
            let reply = whole(
                "206 Partial Content",
                "Content-Range: bytes 0-2/3\r\n",
                b"abc",
            );
            let app = Script::default().pooled(&policy, cap, vec![reply]).await;
            let result = run(&app, "albums", get(Some(length))).await;
            assert!(matches!(result, Ok(s3::Answer::Get(Some(o))) if o.body == b"abc"));
            assert_eq!(policy.bodies.available_permits(), 3);
        }
    }

    #[tokio::test]
    async fn local_range_caps_an_ignored_range() {
        let policy = ConnectPolicy::default();
        let app = Script::default()
            .pooled(&policy, 16 << 20, vec![whole("200 OK", "", b"abcd")])
            .await;
        assert_eq!(
            run(&app, "albums", get(Some(3))).await.unwrap_err(),
            Failure::TooLarge
        );
    }

    #[tokio::test]
    async fn local_get_stops_at_the_binding_cap_before_the_body_ends() {
        for response in [
            "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nabcd\r\n",
        ] {
            let reply = Reply::Last(response.as_bytes().to_vec());
            let policy = ConnectPolicy::default();
            let app = Script::default().pooled(&policy, 3, vec![reply]).await;
            assert_eq!(
                run(&app, "albums", get(None)).await.unwrap_err(),
                Failure::TooLarge
            );
        }
    }

    #[tokio::test]
    async fn local_whole_get_charges_the_answer_on_one_request() {
        for reply in [
            whole("200 OK", "", b"abc"),
            send(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n2\r\nbc\r\n0\r\n\r\n",
            ),
        ] {
            let policy = ConnectPolicy::default();
            let _held = s3::reserve(&policy, (256 << 20) - 3).unwrap();
            let script = Script::default();
            let app = script.pooled(&policy, 16 << 20, vec![reply]).await;
            let result = run(&app, "albums", get(None)).await;
            assert!(matches!(result, Ok(s3::Answer::Get(Some(o))) if o.body == b"abc"));
            assert_eq!(script.heard.lock().unwrap().len(), 1);
            assert_eq!(policy.bodies.available_permits(), 3);
        }
    }

    #[tokio::test]
    async fn local_body_budget_waits_for_the_bucket_check() {
        let mut policy = ConnectPolicy::default();
        policy.cluster_bucket = Some(cluster());
        let _held = s3::reserve(&policy, 256 << 20).unwrap();
        let app = app(policy, "s3://KEY:password@objects.example/ours?region=r");
        assert!(matches!(
            run(&app, "albums", put(3, false, None)).await,
            Err(Failure::NotAllowed(_))
        ));
    }

    #[tokio::test]
    async fn local_body_budget_waits_for_checkout() {
        let policy = ConnectPolicy::default();
        let app = Script::default()
            .pooled(&policy, 16 << 20, vec![Reply::Stall])
            .await;
        let mut first = std::pin::pin!(run(&app, "albums", Request::Head("key".into())));
        assert!(futures_util::poll!(&mut first).is_pending());
        assert_eq!(app.counts("photos"), Some((0, 1, 0)));
        for request in [put(3, false, None), get(Some(3))] {
            let mut waiting = std::pin::pin!(run(&app, "albums", request));
            assert!(futures_util::poll!(&mut waiting).is_pending());
            assert_eq!(policy.bodies.available_permits(), 256 << 20);
        }
    }

    #[test]
    fn local_body_budget_is_shared_by_app() {
        let node = ConnectPolicy::default();
        let app = || ConnectPolicy::default().sharing(&node).one_of(2);
        let (a, b) = (app(), app());
        let half = s3::reserve(&a, 128 << 20).unwrap();
        assert!(matches!(s3::reserve(&a.clone(), 1), Err(Error::Busy)));
        let other = s3::reserve(&b, 128 << 20).unwrap();
        assert_eq!(node.bodies.available_permits(), 0);
        drop((half, other));
        assert_eq!(node.bodies.available_permits(), 256 << 20);
    }

    #[tokio::test]
    async fn local_small_share_can_check_a_bucket_and_list() {
        let mut policy = ConnectPolicy::default().one_of(64);
        policy.cluster_bucket = Some(cluster());
        let script = Script::default();
        script
            .replies
            .lock()
            .unwrap()
            .extend([missing(), missing(), empty()]);
        let target = Arc::new(Target::parse("photos", URL).unwrap());
        guard::verify(&policy, &target, call!(), || script.open(&target))
            .await
            .unwrap();
        let app = script.pooled(&policy, 16 << 20, vec![empty()]).await;
        let list = Request::List(
            String::new(),
            wit::ListOptions {
                after: None,
                limit: None,
                timeout_ms: None,
            },
        );
        assert!(matches!(
            run(&app, "albums", list).await,
            Ok(s3::Answer::List(_))
        ));
    }

    #[tokio::test]
    async fn local_cancelling_a_read_returns_both_reservations() {
        for (range, reply) in [
            (Some(3), Reply::Stall),
            (None, send("HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n")),
            (
                None,
                send("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n"),
            ),
        ] {
            let policy = ConnectPolicy::default().one_of(2);
            let app = Script::default()
                .pooled(&policy, 16 << 20, vec![reply])
                .await;
            {
                let mut reading = std::pin::pin!(run(&app, "albums", get(range)));
                tokio::select! {
                    result = &mut reading => panic!("read ended early {result:?}"),
                    () = async {
                        while policy.bodies.available_permits() == 256 << 20 {
                            tokio::task::yield_now().await;
                        }
                    } => {}
                }
                assert_eq!(policy.bodies.available_permits(), (256 << 20) - 3);
                assert_eq!(policy.app_bodies.available_permits(), (128 << 20) - 3);
            }
            assert_eq!(policy.bodies.available_permits(), 256 << 20);
            assert_eq!(policy.app_bodies.available_permits(), 128 << 20);
            assert_eq!(app.counts("photos"), Some((0, 0, 0)));
        }
    }

    #[tokio::test]
    async fn local_guard_reserves_a_page_only_after_opening() {
        let mut policy = ConnectPolicy::default();
        policy.cluster_bucket = Some(cluster());
        let script = Script::default();
        script
            .replies
            .lock()
            .unwrap()
            .extend([missing(), missing(), empty()]);
        let target = Arc::new(Target::parse("photos", URL).unwrap());
        guard::verify(&policy, &target, call!(), || {
            assert_eq!(policy.bodies.available_permits(), 256 << 20);
            script.open(&target)
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn local_whole_get_stops_when_growth_would_exhaust_the_budget() {
        for reply in [
            whole("200 OK", "", b"abcd"),
            send(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nab\r\n2\r\ncd\r\n0\r\n\r\n",
            ),
        ] {
            let policy = ConnectPolicy::default();
            let _held = s3::reserve(&policy, (256 << 20) - 3).unwrap();
            let script = Script::default();
            let app = script.pooled(&policy, 16 << 20, vec![reply]).await;
            assert!(matches!(
                run(&app, "albums", get(None)).await,
                Err(Failure::Unavailable(_))
            ));
            assert_eq!(script.heard.lock().unwrap().len(), 1);
            assert_eq!(policy.bodies.available_permits(), 3);
            assert_eq!(app.counts("photos"), Some((0, 0, 0)));
        }
    }

    #[test]
    fn local_provider_errors_have_metric_labels() {
        for error in [
            Failure::Conflict,
            Failure::Bucket(403, "AccessDenied".into()),
        ] {
            assert!(
                crate::metrics::CONNECT_ERRORS.contains(&error.error_kind()),
                "{error:?}"
            );
        }
    }

    #[tokio::test]
    async fn local_provider_text_survives_a_retryable_error() {
        let reply = whole(
            "503 Service Unavailable",
            "",
            b"<Error><Code>SlowDown</Code><Message>reduce requests for KEY</Message></Error>",
        );
        let app = Script::default()
            .pooled(&ConnectPolicy::default(), 3, vec![reply])
            .await;
        let (answer, log) =
            crate::connect::tests::support::logged(run(&app, "albums", get(None))).await;
        let error = answer.unwrap_err();
        assert!(matches!(error, Failure::Unavailable(_)));
        assert!(!format!("{:?}", error.into_s3()).contains("reduce requests"));
        assert_eq!(log.matches("reduce requests").count(), 1, "{log}");
        assert!(!log.contains("KEY"), "{log}");
    }

    #[tokio::test]
    async fn local_provider_text_is_logged_once_at_debug() {
        let reply = whole("403 Forbidden", "",
            b"<Error><Code>AccessDenied</Code><Message>check account KEY password\npass\nword now</Message></Error>");
        let app = Script::default()
            .pooled(&ConnectPolicy::default(), 3, vec![reply])
            .await;
        let (answer, log) =
            crate::connect::tests::support::logged(run(&app, "albums", get(None))).await;
        let wit::Error::Bucket(e) = answer.unwrap_err().into_s3() else {
            panic!("expected a bucket error")
        };
        assert_eq!((e.status, e.code.as_str()), (403, "AccessDenied"));
        assert_eq!(log.matches("check account").count(), 1, "{log}");
        let line = log
            .lines()
            .find(|line| line.contains("check account"))
            .unwrap();
        assert!(
            line.contains("DEBUG") && line.contains("photos") && line.contains("now"),
            "{line}"
        );
        assert!(!log.contains("KEY") && !log.contains("password"), "{log}");
    }

    #[tokio::test]
    async fn local_identity_or_unconfirmed_marker_stops_before_a_request() {
        let script = Script::default();
        let ours = cluster();
        for style in ["host", "path"] {
            let url = format!("s3://KEY:password@OBJECTS.example/ours/in?region=r&style={style}");
            assert!(matches!(
                script.check(&ours, &url, vec![]).await,
                Err(Failure::NotAllowed(_))
            ));
        }
        let path = Path::from(NAME);
        ours.store.put(&path, "reserved".into()).await.unwrap();
        assert!(matches!(
            script.check(&ours, URL, vec![]).await,
            Err(Failure::Unavailable(_))
        ));
        assert!(script.heard.lock().unwrap().is_empty());
        assert_eq!(
            ours.store.get_range(&path, 0..64).await.unwrap(),
            "reserved"
        );
    }

    #[tokio::test]
    async fn local_marker_is_created_once_then_both_locations_are_asked() {
        let script = Script::default();
        let ours = cluster();
        for replies in [vec![marker()], vec![denied(), marker()]] {
            assert!(matches!(
                script.check(&ours, URL, replies).await,
                Err(Failure::NotAllowed(_))
            ));
        }
        let read = || async {
            ours.store
                .get_range(&Path::from(NAME), 0..64)
                .await
                .unwrap()
        };
        let value = read().await;
        let (first, id) = std::str::from_utf8(&value)
            .unwrap()
            .trim_end()
            .split_once('\n')
            .unwrap();
        assert_eq!(first, FIRST.trim_end());
        assert_eq!(id.len(), 32);
        script
            .check(
                &ours,
                URL,
                vec![missing(), whole("200 OK", "", b"other"), empty()],
            )
            .await
            .unwrap();
        assert_eq!(read().await, value);
        let long = format!("{FIRST}{}", "x".repeat(100));
        assert!(matches!(
            script
                .check(&ours, URL, vec![whole("200 OK", "", long.as_bytes())])
                .await,
            Err(Failure::NotAllowed(_))
        ));
        let heard = script.heard.lock().unwrap();
        assert_eq!(heard.len(), 7);
        assert!(heard[0].starts_with("GET /bkt/prod/wasmkeep-cluster "));
        assert!(heard[2].starts_with("GET /bkt/wasmkeep-cluster "));
        assert!(heard[0].contains("range: bytes=0-63"));
        assert!(heard[5].contains("max-keys=1000&prefix=in%2F"));
        assert!(heard.iter().all(|h| !h.contains(id)));
    }

    async fn check_page(ours: &Arc<s3::ClusterBucket>, entries: &str) -> Result<(), Failure> {
        let page = whole("200 OK", "", listing(entries).as_bytes());
        Script::default()
            .check(ours, URL, vec![denied(), denied(), page])
            .await
    }

    #[tokio::test]
    async fn local_guard_skips_keys_the_store_cannot_spell() {
        let ours = cluster();
        let tag = ours
            .store
            .put(&Path::from("in/photos/z"), "example".into())
            .await
            .unwrap()
            .e_tag
            .unwrap();
        let skipped = entry("in/a//b") + &entry("in/photos/");
        check_page(&ours, &skipped).await.unwrap();
        let same = entry("in/photos/z").replace("abc", &tag);
        assert!(matches!(
            check_page(&ours, &format!("{skipped}{same}")).await,
            Err(Failure::NotAllowed(_))
        ));
        let absent = entry("in/photos/a");
        check_page(&ours, &format!("{skipped}{absent}{same}"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn local_guard_retries_a_changed_etag() {
        let ours = cluster();
        ours.store
            .put(&Path::from("in/document"), "example".into())
            .await
            .unwrap();
        assert!(matches!(
            check_page(&ours, &entry("in/document")).await,
            Err(Failure::Unavailable(_))
        ));
    }

    #[tokio::test]
    async fn local_guard_retries_a_changed_size() {
        let ours = cluster();
        let tag = ours
            .store
            .put(&Path::from("in/document"), "longer text".into())
            .await
            .unwrap()
            .e_tag
            .unwrap();
        assert!(matches!(
            check_page(&ours, &entry("in/document").replace("abc", &tag)).await,
            Err(Failure::Unavailable(_))
        ));
    }

    #[tokio::test]
    async fn local_match_behind_denied_markers_and_inconclusive_checks() {
        let script = Script::default();
        let ours = cluster();
        let path = Path::from("in/document");
        let tag = ours
            .store
            .put(&path, "example".into())
            .await
            .unwrap()
            .e_tag
            .unwrap();
        let xml = listing(&entry("in/document").replace("abc", &tag));
        let listed = || whole("200 OK", "", xml.as_bytes());
        assert!(matches!(
            script
                .check(&ours, URL, vec![denied(), denied(), listed()])
                .await,
            Err(Failure::NotAllowed(_))
        ));
        ours.store.delete(&path).await.unwrap();
        script
            .check(&ours, URL, vec![denied(), denied(), listed()])
            .await
            .unwrap();
        for replies in [
            vec![Reply::Last(vec![])],
            vec![missing(), refused("503 Busy", "Busy")],
            vec![missing(), missing(), Reply::Last(vec![])],
            vec![missing(), missing(), whole("200 OK", "", b"broken")],
        ] {
            assert!(matches!(
                script.check(&ours, URL, replies).await,
                Err(Failure::Unavailable(_))
            ));
        }
    }

    #[tokio::test]
    async fn local_operations_use_the_prefix_conditions_caps_and_link_policy() {
        let script = Script::default();
        let target = Arc::new(
            Target::parse("photos", "s3+http://KEY:password@127.0.0.1/bkt/in?region=r").unwrap(),
        );
        let xml = listing(&entry("in/a//b"));
        script.replies.lock().unwrap().extend([
            whole("200 OK", "ETag: \"v1\"\r\n", b""),
            refused("412 Precondition Failed", "PreconditionFailed"),
            send("HTTP/1.1 200 OK\r\nContent-Length: 7\r\n\r\n"),
            whole(
                "206 Partial Content",
                "Content-Range: bytes 1-2/7\r\n",
                b"bc",
            ),
            whole("200 OK", "", xml.as_bytes()),
            whole("204 No Content", "", b""),
        ]);
        let request = async |q: Request| {
            let mut c = script.open(&target).await.unwrap();
            let log = s3::Log {
                server: &Default::default(),
                app: "photos",
                binding: "photos",
            };
            q.run(&mut c, soon(5000), (1, 3), &ConnectPolicy::default(), log)
                .await
                .map_err(Failure::from)
        };
        let s3::Answer::Put(tag) = request(put(3, true, None)).await.unwrap() else {
            panic!("no tag")
        };
        assert_eq!(tag.as_deref(), Some("\"v1\""));
        assert!(matches!(
            request(put(3, false, tag.as_deref())).await,
            Err(Failure::Conflict)
        ));
        let s3::Answer::Head(Some(info)) = request(Request::Head("key".into())).await.unwrap()
        else {
            panic!("no metadata")
        };
        assert_eq!(info.size, 7);
        let get = Request::Get(
            "key".into(),
            wit::GetOptions {
                range: Some(wit::ByteRange {
                    offset: 1,
                    length: 2,
                }),
                timeout_ms: None,
            },
        );
        let s3::Answer::Get(Some(obj)) = request(get).await.unwrap() else {
            panic!("no object")
        };
        assert_eq!(obj.body, b"bc");
        assert_eq!(obj.info.size, 7);
        let list = Request::List(
            "a".into(),
            wit::ListOptions {
                after: None,
                limit: None,
                timeout_ms: None,
            },
        );
        let s3::Answer::List(page) = request(list).await.unwrap() else {
            panic!("no page")
        };
        assert_eq!(page.entries[0].key, "a//b");
        request(Request::Delete("key".into())).await.unwrap();
        let policy = ConnectPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
        for link in [download(), upload()] {
            assert!(matches!(
                link.link(&target, &ConnectPolicy::default(), soon(5000))
                    .await,
                Err(Failure::Unavailable(_))
            ));
            let Some(s3::Answer::Link(url)) =
                link.link(&target, &policy, soon(5000)).await.unwrap()
            else {
                panic!("no link")
            };
            assert!(url.starts_with("http://127.0.0.1/bkt/in/key?"));
            assert!(!url.contains("password"));
        }
        let heard = script.heard.lock().unwrap();
        assert_eq!(heard.len(), 6);
        assert!(heard[0].contains("if-none-match: *"));
        assert!(heard[1].contains("if-match: \"v1\""));
        assert!(heard[3].contains("range: bytes=1-2"));
        assert!(heard[4].contains("max-keys=1&prefix=in%2Fa"));
        assert!(heard[5].starts_with("DELETE /bkt/in/key "));
    }

    #[tokio::test]
    async fn local_lost_answers_and_reflected_credentials() {
        let script = Script::default();
        let target = Arc::new(Target::parse("photos", URL).unwrap());
        for reply in [Reply::Last(vec![]), Reply::Stall] {
            script.replies.lock().unwrap().push_back(reply);
            let mut c = script.open(&target).await.unwrap();
            assert!(matches!(
                c.delete("x", call!(100)).await,
                Err(Error::Connect(Failure::Unknown(_)))
            ));
        }
        script.replies.lock().unwrap().extend([
            Reply::Last(vec![]),
            refused("400 Bad Request", "KEYpassword"),
        ]);
        let mut c = script.open(&target).await.unwrap();
        assert!(matches!(
            c.get("x", None, call!()).await,
            Err(Error::Connect(Failure::Unavailable(_)))
        ));
        let mut c = script.open(&target).await.unwrap();
        let f = Failure::from(c.head("x", call!()).await.unwrap_err());
        assert_eq!(f, Failure::Bucket(400, "Status400".into()));
        assert_eq!(f.error_kind(), "bucket");
    }

    #[tokio::test]
    async fn local_check_precedes_both_links_and_writes() {
        let mut policy = ConnectPolicy::default();
        let ours = cluster();
        policy.cluster_bucket = Some(ours.clone());
        let own = "s3://KEY:password@objects.example/ours/another?region=r";
        let app = app(policy, own);
        for request in [upload(), download(), put(3, false, None)] {
            assert!(matches!(
                run(&app, "_front", request).await,
                Err(Failure::NotAllowed(_))
            ));
        }
        let forbidden = "s3+http://KEY:changed@127.0.0.1/bkt?region=r";
        rotate(&app, forbidden);
        for request in [upload(), download()] {
            assert!(matches!(
                run(&app, "albums", request).await,
                Err(Failure::Unavailable(_))
            ));
        }
        let err = s3::check_bucket(
            "photos",
            own,
            ours.store.clone(),
            "prod",
            ours.identity.clone().unwrap(),
        )
        .await
        .unwrap_err();
        assert!(!format!("{err:?}").contains("password"));
    }

    #[tokio::test]
    async fn reads_reuse_a_connection_but_each_write_is_fresh() {
        let server = Server::with(vec![
            missing(),
            missing(),
            missing(),
            whole("200 OK", "", b""),
            whole("204 No Content", "", b""),
        ])
        .await;
        let policy = ConnectPolicy::allowing(vec![server.addr.to_string().parse().unwrap()]);
        let url = format!("s3+http://KEY:password@{}/bkt/in?region=r", server.addr);
        let app = app(policy, &url);
        for request in [
            Request::Head("key".into()),
            Request::Head("key".into()),
            put(3, false, None),
            Request::Delete("key".into()),
        ] {
            run(&app, "albums", request).await.unwrap();
        }
        assert_eq!(server.asked().len(), 5);
        // Marker, two reads on one socket, PUT, DELETE.
        assert_eq!(
            server.accepted.load(std::sync::atomic::Ordering::Relaxed),
            4
        );
    }

    #[tokio::test]
    async fn a_changed_key_is_checked_again_before_signing() {
        let ours = cluster();
        let tag = ours
            .store
            .put(&Path::from("in/document"), "example".into())
            .await
            .unwrap()
            .e_tag
            .unwrap();
        let listed = |tag: &str| {
            let xml = listing(&(entry("in/a//b") + &entry("in/document").replace("abc", tag)));
            whole("200 OK", "", xml.as_bytes())
        };
        let server = Server::with(vec![
            missing(),
            missing(),
            listed("older"),
            missing(),
            missing(),
            listed(&tag),
        ])
        .await;
        let mut policy = ConnectPolicy::allowing(vec![server.addr.to_string().parse().unwrap()]);
        policy.cluster_bucket = Some(ours);
        let url = format!("s3+http://KEY:password@{}/bkt/in?region=r", server.addr);
        let app = app(policy, &url);
        assert!(matches!(
            run(&app, "albums", download()).await,
            Err(Failure::Unavailable(_))
        ));
        assert!(matches!(
            run(&app, "albums", download()).await,
            Err(Failure::NotAllowed(_))
        ));
        assert_eq!(server.asked().len(), 6);
    }

    #[tokio::test]
    async fn a_link_checks_once_waits_and_checks_again_after_a_rotation() {
        let server = Server::with(vec![
            refused("503 Busy", "Busy"),
            missing(),
            denied(),
            empty(),
            marker(),
        ])
        .await;
        let mut policy = ConnectPolicy::allowing(vec![server.addr.to_string().parse().unwrap()]);
        policy.cluster_bucket = Some(cluster());
        let url = format!("s3+http://KEY:password@{}/bkt/in?region=r", server.addr);
        let app = app(policy, &url);
        assert!(matches!(
            run(&app, "other", download()).await,
            Err(Failure::NotAllowed(_))
        ));
        assert!(server.asked().is_empty());
        assert!(matches!(
            run(&app, "albums", download()).await,
            Err(Failure::Unavailable(_))
        ));
        let (a, b) = tokio::join!(
            run(&app, "_front", upload()),
            run(&app, "albums", download())
        );
        assert!(matches!(a, Ok(s3::Answer::Link(_))), "{a:?}");
        assert!(matches!(b, Ok(s3::Answer::Link(_))), "{b:?}");
        assert_eq!(server.asked().len(), 4);
        rotate(&app, &url.replace("password", "changed"));
        assert!(matches!(
            run(&app, "albums", upload()).await,
            Err(Failure::NotAllowed(_))
        ));
        assert_eq!(server.asked().len(), 5);
    }

    pub(super) async fn against_bucket(policy: ConnectPolicy, url: &str) {
        let app = app(policy, url);
        let call = async |request| run(&app, "albums", request).await;
        let s3::Answer::Put(Some(tag)) = call(put(3, true, None)).await.unwrap() else {
            panic!("no ETag")
        };
        assert!(matches!(
            call(put(4, true, None)).await,
            Err(Failure::Conflict)
        ));
        assert!(matches!(
            call(put(4, false, Some("\"wrong\""))).await,
            Err(Failure::Conflict)
        ));
        call(put(4, false, Some(&tag))).await.unwrap();
        let s3::Answer::Head(Some(info)) = run(&app, "_front", Request::Head("key".into()))
            .await
            .unwrap()
        else {
            panic!("missing")
        };
        assert_eq!(info.size, 4);
        let s3::Answer::Get(Some(obj)) = call(Request::Get(
            "key".into(),
            wit::GetOptions {
                range: Some(wit::ByteRange {
                    offset: 1,
                    length: 2,
                }),
                timeout_ms: None,
            },
        ))
        .await
        .unwrap() else {
            panic!("missing")
        };
        assert_eq!(obj.body, [1, 1]);
        let s3::Answer::List(page) = call(Request::List(
            String::new(),
            wit::ListOptions {
                after: None,
                limit: Some(1),
                timeout_ms: None,
            },
        ))
        .await
        .unwrap() else {
            panic!("no page")
        };
        assert_eq!(page.entries[0].key, "key");
        for link in [download(), upload()] {
            assert!(matches!(call(link).await, Ok(s3::Answer::Link(_))));
        }
        call(Request::Delete("key".into())).await.unwrap();
    }
}
