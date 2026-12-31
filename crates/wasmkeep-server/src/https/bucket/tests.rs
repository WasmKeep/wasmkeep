use super::*;

use object_store::memory::InMemory;

const HOST: &str = "shop.example.com";
const AT: &str = "https://authority.test/directory";
const TOKEN: &str = "abcdefghijklmnopqrstuvwxyz-_0123";

/// Bytes that are found again wherever they are written to.
const KEY: &[u8] = b"these bytes stand for a private key, which nobody may see";

fn private() -> PrivateKey {
    PrivateKey::new(Zeroizing::new(KEY.to_vec()))
}

fn account() -> Account {
    Account {
        directory: AT.into(),
        key: private(),
    }
}

fn certificate() -> Certificate {
    Certificate {
        directory: AT.into(),
        chain: "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n".into(),
        key: private(),
    }
}

fn order() -> Order {
    Order {
        claim: Some(Claim {
            node: "node-1".into(),
            id: "00c0ffee00c0ffee".into(),
            at_ms: 1_803_902_400_000,
        }),
        attempt: Some(Attempt {
            id: "0123456789abcdef".into(),
            directory: AT.into(),
            address: Some("https://authority.test/order/7".into()),
            asked: true,
        }),
        failures: 2,
        not_before_ms: 1_803_902_500_000,
        asked: [1_803_000_000_000, 1_803_500_000_000]
            .map(|at_ms| Asked {
                at_ms,
                directory: AT.into(),
            })
            .into(),
        renewal: Some(Renewal {
            seq: 4,
            again_ms: 1_803_600_000_000,
            at_ms: Some(1_803_700_000_000),
        }),
        why: Some("the answer was not there".into()),
        attempted_ms: Some(1_803_902_400_000),
        serves: Some((4, 1_804_000_000_000)),
        given_up: Some(3),
    }
}

fn bucket_of(keys: &[SecretsKey]) -> (Arc<dyn ObjectStore>, CertificateStore) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let ours = CertificateStore::new(Arc::clone(&store), "/prod/", "acme", "shop", keys.to_vec());
    (store, ours)
}

/// Pins the format. The object was made by another implementation, from ADR 0016 and what
/// this module says.
#[test]
fn a_known_object_still_opens_and_seals_the_same() {
    let key = SecretsKey::from_text(&"11".repeat(32), "k").unwrap();
    let place = Place::new("prod", "acme", "shop");
    let name = "tls/shop.example.com/cert/0000000000000003";
    let plain = joined([b"a".as_slice(), b"bc", b""]);
    let known = include_str!("known_object.txt");
    let sealed = SEALED.seal_with_nonce(&key, &place, name, &plain, [7; 12]);
    assert_eq!(String::from_utf8(sealed.unwrap()).unwrap(), known);
    let opened = SEALED.open(&[key], &place, name, known.as_bytes()).unwrap();
    assert_eq!(opened, plain);
}

#[test]
fn a_sealed_object_of_a_later_form_is_refused_here_too() {
    let key = SecretsKey::from_text(&"11".repeat(32), "k").unwrap();
    let place = Place::new("prod", "acme", "shop");
    let name = "tls/shop.example.com/cert/0000000000000003";
    let later = include_str!("known_object.txt").replacen("wasmkeep-tls 1", "wasmkeep-tls 2", 1);
    let e = SEALED.open(&[key], &place, name, later.as_bytes());
    assert!(matches!(e, Err(SecretsError::Malformed)), "{e:?}");
}

#[tokio::test]
async fn what_is_stored_is_read_again() {
    let key = SecretsKey::generate().unwrap();
    let (store, ours) = bucket_of(std::slice::from_ref(&key));
    assert_eq!(ours.account().await.unwrap(), None);
    assert_eq!(ours.order(HOST).await.unwrap(), None);
    assert_eq!(ours.current(HOST).await.unwrap(), None);
    assert_eq!(ours.order_key(HOST, "a1").await.unwrap(), None);
    assert_eq!(ours.challenge(HOST, TOKEN).await.unwrap(), None);
    let missing = ours.certificate(HOST, 1).await.unwrap_err();
    assert!(matches!(missing, TlsError::Missing(_)), "{missing}");

    let made = ours.write_account(&key, &account(), None).await.unwrap();
    assert_eq!(
        ours.account().await.unwrap().unwrap(),
        (account(), made.unwrap())
    );
    let made = ours.write_order(HOST, &order(), None).await.unwrap();
    assert_eq!(
        ours.order(HOST).await.unwrap().unwrap(),
        (order(), made.unwrap())
    );
    assert!(
        ours.create_order_key(&key, HOST, "a1", &private())
            .await
            .unwrap()
    );
    assert_eq!(ours.order_key(HOST, "a1").await.unwrap(), Some(private()));
    assert_eq!(
        ours.add_certificate(&key, HOST, &certificate(), 0)
            .await
            .unwrap(),
        1
    );
    assert_eq!(ours.certificate(HOST, 1).await.unwrap(), certificate());
    let made = ours.make_current(HOST, 1, None).await.unwrap();
    assert_eq!(
        ours.current(HOST).await.unwrap().unwrap(),
        (1, made.unwrap())
    );
    assert!(
        ours.create_challenge(HOST, TOKEN, "an answer")
            .await
            .unwrap()
    );
    let answer = ours.challenge(HOST, TOKEN).await.unwrap();
    assert_eq!(answer.as_deref(), Some("an answer"));

    let mut names: Vec<_> = store.list(None).try_collect::<Vec<_>>().await.unwrap();
    names.sort_by(|a, b| a.location.cmp(&b.location));
    let names: Vec<_> = names.iter().map(|m| m.location.as_ref()).collect();
    assert_eq!(
        names,
        [
            "prod/apps/acme/shop/tls/account",
            "prod/apps/acme/shop/tls/shop.example.com/cert/0000000000000001",
            "prod/apps/acme/shop/tls/shop.example.com/challenge/abcdefghijklmnopqrstuvwxyz-_0123",
            "prod/apps/acme/shop/tls/shop.example.com/current",
            "prod/apps/acme/shop/tls/shop.example.com/key/a1",
            "prod/apps/acme/shop/tls/shop.example.com/order",
        ]
    );
}

/// The key, in the ways that code writes bytes: as they are, as `Debug` prints them, in hex
/// and in base64 from each of the three places a group of it begins at.
fn holds_the_key(text: &[u8]) -> bool {
    use base64::Engine as _;
    let base64 = |from: usize| {
        let len = (KEY.len() - from) / 3 * 3;
        let coded = base64::engine::general_purpose::STANDARD_NO_PAD.encode(&KEY[from..][..len]);
        coded.into_bytes()
    };
    let listed = format!("{KEY:?}");
    let mut ways = vec![
        KEY.to_vec(),
        crate::secrets::hex(KEY).into_bytes(),
        listed.trim_matches(['[', ']']).into(),
    ];
    ways.extend((0..3).map(base64));
    let mut parts = ways.iter().map(|way| &way[8..32]);
    parts.any(|part| text.windows(part.len()).any(|w| w == part))
}

#[tokio::test]
async fn the_key_is_in_no_object_nor_error_nor_debug() {
    assert!(holds_the_key(format!("{:?}", KEY).as_bytes()));
    let key = SecretsKey::generate().unwrap();
    let (store, ours) = bucket_of(std::slice::from_ref(&key));
    ours.write_account(&key, &account(), None).await.unwrap();
    ours.create_order_key(&key, HOST, "a1", &private())
        .await
        .unwrap();
    ours.add_certificate(&key, HOST, &certificate(), 0)
        .await
        .unwrap();
    let all: Vec<_> = store.list(None).try_collect().await.unwrap();
    assert_eq!(all.len(), 3);
    let mut said = format!(
        "{:?} {:?} {:?} {ours:?}",
        account(),
        certificate(),
        private()
    );
    // Opened well, and not what it should hold.
    let place = ours.place();
    for name in ["tls/account", "tls/shop.example.com/cert/0000000000000002"] {
        let sealed = SEALED.seal(&key, &place, name, KEY).unwrap();
        store.put(&ours.path(name), sealed.into()).await.unwrap();
    }
    for refused in [
        ours.account().await.map(drop),
        ours.certificate(HOST, 2).await.map(drop),
    ] {
        let refused = refused.unwrap_err();
        assert!(matches!(refused, TlsError::Unknown(_)));
        said.push_str(&format!("{refused} {refused:?}"));
    }
    assert!(!holds_the_key(said.as_bytes()), "{said}");
    for object in all {
        let body = store.get(&object.location).await.unwrap();
        let body = body.bytes().await.unwrap();
        assert!(!holds_the_key(&body), "{}", object.location);
    }
}

/// Whoever writes the bucket cannot have one app, or one name, served with what is
/// another's.
#[tokio::test]
async fn an_object_opens_at_its_own_place_alone() {
    let key = SecretsKey::generate().unwrap();
    let keys = std::slice::from_ref(&key);
    let (store, ours) = bucket_of(keys);
    ours.write_account(&key, &account(), None).await.unwrap();
    ours.create_order_key(&key, HOST, "a1", &private())
        .await
        .unwrap();
    ours.add_certificate(&key, HOST, &certificate(), 0)
        .await
        .unwrap();
    let of =
        |prefix, app| CertificateStore::new(Arc::clone(&store), prefix, "acme", app, keys.to_vec());
    let other = "www.example.com";
    let copy = async |from: &str, to: &CertificateStore, at: &str| {
        let (from, to) = (ours.path(from), to.path(at));
        store.copy(&from, &to).await.unwrap();
    };
    let cert = |host: &str, n: u64| certificate_name(host, n).unwrap();
    let tampered = |e: TlsError| {
        assert!(
            matches!(e, TlsError::Sealed(_, SecretsError::Tampered)),
            "{e}"
        )
    };

    copy(&cert(HOST, 1), &ours, &cert(other, 1)).await;
    tampered(ours.certificate(other, 1).await.unwrap_err());
    copy(&cert(HOST, 1), &ours, &cert(HOST, 2)).await;
    tampered(ours.certificate(HOST, 2).await.unwrap_err());
    copy(
        "tls/shop.example.com/key/a1",
        &ours,
        "tls/shop.example.com/key/a2",
    )
    .await;
    tampered(ours.order_key(HOST, "a2").await.unwrap_err());
    copy(&cert(HOST, 1), &ours, "tls/shop.example.com/key/a3").await;
    tampered(ours.order_key(HOST, "a3").await.unwrap_err());
    for elsewhere in [of("prod", "blog"), of("staging", "shop")] {
        copy(&cert(HOST, 1), &elsewhere, &cert(HOST, 1)).await;
        tampered(elsewhere.certificate(HOST, 1).await.unwrap_err());
        copy("tls/account", &elsewhere, "tls/account").await;
        tampered(elsewhere.account().await.unwrap_err());
    }
    // It is still good where it is, for who has its key.
    of("prod", "shop").certificate(HOST, 1).await.unwrap();
    let another = vec![SecretsKey::generate().unwrap()];
    let stranger = CertificateStore::new(Arc::clone(&store), "prod", "acme", "shop", another);
    let e = stranger.account().await.unwrap_err();
    let TlsError::Sealed(_, SecretsError::UnknownKey(id)) = e else {
        panic!("{e}");
    };
    assert_eq!(id, key.id());
    // A set of secrets is another kind of object, even under the same name.
    let sealed = crate::secrets::seal(&key, &ours.place(), 1, &Default::default()).unwrap();
    store
        .put(&ours.path("tls/account"), sealed.into())
        .await
        .unwrap();
    let e = ours.account().await.unwrap_err();
    assert!(
        matches!(e, TlsError::Sealed(_, SecretsError::Malformed)),
        "{e}"
    );
}

#[test]
fn an_order_is_read_as_it_is_written_and_no_other_way() {
    let nothing = Order::default();
    for order in [nothing, order()] {
        assert_eq!(Order::parse(&order.text()), Some(order));
    }
    let good = order().text();
    assert_eq!(
        good,
        "wasmkeep-tls-order 1\n\
         claim node-1 00c0ffee00c0ffee 1803902400000\n\
         attempt 0123456789abcdef https://authority.test/directory \
         https://authority.test/order/7 asked\n\
         failures 2\n\
         not-before 1803902500000\n\
         asked 1803000000000 https://authority.test/directory\n\
         asked 1803500000000 https://authority.test/directory\n\
         renewal 4 1803600000000 1803700000000\n\
         why the answer was not there\n\
         attempted 1803902400000\n\
         serves 4 1804000000000\n\
         given-up 3\n"
    );
    let changed = |from: &str, to: &str| {
        let changed = good.replacen(from, to, 1);
        assert_ne!(changed, good);
        changed
    };
    for bad in [
        String::new(),
        changed("order 1", "order 2"),
        changed("order 1", "order 11"),
        changed("failures", "tries"),
        changed("failures 2", "failures 02"),
        changed("failures 2", "failures -2"),
        changed("failures 2\n", ""),
        changed("failures 2\n", "failures 2\nfailures 2\n"),
        changed("failures 2\n", "failures 2\nlater thing\n"),
        changed("order/7 asked", "order/7 more"),
        changed("order/7 asked", "order/7 asked more"),
        changed(" 1803700000000", " soon"),
        changed("not there\n", "not there\n\n"),
        changed("serves 4 ", "serves "),
        changed("given-up 3\n", "given-up 3"),
    ] {
        assert_eq!(Order::parse(&bad), None, "{bad}");
    }
}

#[tokio::test]
async fn a_line_of_text_that_is_not_known_is_refused() {
    let (store, ours) = bucket_of(&[]);
    let put = async |tail: &str, body: &str| {
        let path = ours.path(&format!("tls/{HOST}/{tail}"));
        store.put(&path, body.to_owned().into()).await.unwrap();
    };
    let long = "x".repeat(MAX_TEXT + 1);
    for current in [
        "0000000000000001",
        "wasmkeep-tls-current 2\n0000000000000001\n",
        "wasmkeep-tls-current 1\n1\n",
        "wasmkeep-tls-current 1\n0000000000000001\nmore\n",
        &long,
    ] {
        put("current", current).await;
        assert!(ours.current(HOST).await.is_err(), "{current}");
    }
    put("order", "wasmkeep-tls-order 2\nfailures 0\n").await;
    let e = ours.order(HOST).await.unwrap_err();
    assert!(matches!(e, TlsError::Unknown(_)), "{e}");
    let challenge = format!("challenge/{TOKEN}");
    for answer in ["an answer\n", "wasmkeep-tls-challenge 1\nan answer"] {
        put(&challenge, answer).await;
        assert!(ours.challenge(HOST, TOKEN).await.is_err(), "{answer}");
    }
    // Nor is one written that could not be read.
    let mut odd = order();
    odd.claim.as_mut().unwrap().node = "node 1".into();
    let refused = ours.write_order("a.test", &odd, None).await;
    assert!(refused.is_err());
    let refused = ours.create_challenge("a.test", TOKEN, "two\nlines").await;
    assert!(refused.is_err());
    assert_eq!(ours.order("a.test").await.unwrap(), None);
    // What an authority says is not ours to choose: it is made to fit.
    odd = order();
    odd.why = Some(format!("no\r\nsuch {}", "é".repeat(1_000)));
    ours.write_order("a.test", &odd, None).await.unwrap();
    let (read, _) = ours.order("a.test").await.unwrap().unwrap();
    let why = read.why.unwrap();
    assert!(why.starts_with("no  such é") && why.chars().count() == MAX_WHY);
}

#[tokio::test]
async fn a_name_that_leads_elsewhere_is_refused() {
    let (_, ours) = bucket_of(&[]);
    let long = format!("{}.test", "a.".repeat(130));
    for host in [
        "",
        "account",
        "localhost",
        "..",
        "a..test",
        ".test",
        "test.",
        "a/b.test",
        "../a.test",
        "*.a.test",
        "A.test",
        "-a.test",
        "a-.test",
        "192.0.2.1",
        "[::1]",
        "a_b.test",
        &long,
    ] {
        let e = ours.current(host).await.unwrap_err();
        assert!(matches!(e, TlsError::BadName(_)), "{host}: {e}");
    }
    let long = "a".repeat(129);
    for token in [
        "",
        "short",
        "../../../../current",
        "abcdefghijklmnop/",
        "abcdefghijklmnop.",
        &long,
    ] {
        let e = ours.challenge(HOST, token).await.unwrap_err();
        assert!(matches!(e, TlsError::BadName(_)), "{token}: {e}");
    }
    assert!(ours.order_key(HOST, "../current").await.is_err());
}

/// Two nodes that saw the same: one gets it, and the other is told.
#[tokio::test]
async fn of_two_writers_one_wins() {
    let key = SecretsKey::generate().unwrap();
    let (_, ours) = bucket_of(std::slice::from_ref(&key));
    let by = |node: &str| {
        let mut order = order();
        order.claim.as_mut().unwrap().node = node.into();
        order
    };
    let (a, b) = (by("a"), by("b"));
    let first = tokio::join!(
        ours.write_order(HOST, &a, None),
        ours.write_order(HOST, &b, None)
    );
    let won = [first.0.unwrap(), first.1.unwrap()];
    assert_eq!(won.iter().flatten().count(), 1);
    let (_, version) = ours.order(HOST).await.unwrap().unwrap();
    let moved = ours
        .write_order(HOST, &by("c"), Some(version.clone()))
        .await;
    assert!(moved.unwrap().is_some());
    // One that was away meanwhile.
    let late = ours.write_order(HOST, &by("a"), Some(version)).await;
    assert_eq!(late.unwrap(), None);
    assert_eq!(ours.order(HOST).await.unwrap().unwrap().0, by("c"));

    ours.write_account(&key, &account(), None).await.unwrap();
    let second = ours.write_account(&key, &account(), None).await.unwrap();
    assert_eq!(second, None);
    ours.create_order_key(&key, HOST, "a1", &private())
        .await
        .unwrap();
    assert!(
        !ours
            .create_order_key(&key, HOST, "a1", &private())
            .await
            .unwrap()
    );
    let (_, seen) = {
        ours.make_current(HOST, 1, None).await.unwrap();
        ours.current(HOST).await.unwrap().unwrap()
    };
    ours.make_current(HOST, 3, Some(seen.clone()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ours.make_current(HOST, 2, Some(seen)).await.unwrap(), None);
    assert_eq!(ours.current(HOST).await.unwrap().unwrap().0, 3);
}

/// A node that died between a certificate and `current` left it: its number is not used
/// again, nor is one that is current and gone.
#[tokio::test]
async fn a_certificate_takes_a_number_that_was_never_used() {
    let key = SecretsKey::generate().unwrap();
    let (store, ours) = bucket_of(std::slice::from_ref(&key));
    let certificate = certificate();
    let add = || ours.add_certificate(&key, HOST, &certificate, 0);
    let given = tokio::join!(add(), add(), add());
    let mut given = [given.0.unwrap(), given.1.unwrap(), given.2.unwrap()];
    given.sort_unstable();
    assert_eq!(given, [1, 2, 3]);
    ours.make_current(HOST, 9, None).await.unwrap();
    assert_eq!(add().await.unwrap(), 10);
    let all: Vec<_> = store.list(None).try_collect().await.unwrap();
    assert_eq!(all.len(), 5);
}

/// A client that sends each write again, as one does that got no answer to the first, and
/// tells what came of the second.
#[derive(Debug)]
struct SendsTwice {
    store: Arc<dyn ObjectStore>,
    /// Another writer, and what it writes between the two in place of what is there.
    between: Option<(CertificateStore, SecretsKey, Order, Account)>,
}

impl SendsTwice {
    async fn another_writes(&self, at: &StorePath) {
        let Some((of, key, order, account)) = &self.between else {
            return;
        };
        let name = at.as_ref().rsplit('/').next().unwrap();
        let done = match name {
            "order" => {
                let from = of.order(HOST).await.unwrap().map(|(_, v)| v);
                of.write_order(HOST, order, from).await
            }
            "account" => {
                let from = of.account().await.unwrap().map(|(_, v)| v);
                of.write_account(key, account, from).await
            }
            "current" => {
                let from = of.current(HOST).await.unwrap().map(|(_, v)| v);
                of.make_current(HOST, 7, from).await
            }
            _ => return,
        };
        assert!(done.unwrap().is_some());
    }
}

impl std::fmt::Display for SendsTwice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SendsTwice")
    }
}

#[async_trait::async_trait]
impl ObjectStore for SendsTwice {
    async fn put_opts(
        &self,
        at: &StorePath,
        body: PutPayload,
        how: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let _ = self.store.put_opts(at, body.clone(), how.clone()).await;
        self.another_writes(at).await;
        self.store.put_opts(at, body, how).await
    }

    async fn put_multipart_opts(
        &self,
        at: &StorePath,
        how: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.store.put_multipart_opts(at, how).await
    }

    async fn get_opts(
        &self,
        at: &StorePath,
        how: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.store.get_opts(at, how).await
    }

    fn delete_stream(
        &self,
        all: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.store.delete_stream(all)
    }

    fn list(
        &self,
        under: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.store.list(under)
    }

    async fn list_with_delimiter(
        &self,
        under: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.store.list_with_delimiter(under).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        how: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.store.copy_opts(from, to, how).await
    }
}

/// A claim that landed is the node's own, also when its client was refused for it: it would
/// else wait for its own claim to end. A certificate is not stored twice.
#[tokio::test]
async fn a_write_that_was_sent_twice_is_known_as_ours() {
    let key = SecretsKey::generate().unwrap();
    let store = Arc::new(SendsTwice {
        store: Arc::new(InMemory::new()),
        between: None,
    });
    let ours = CertificateStore::new(store, "", "acme", "shop", vec![key.clone()]);
    let first = ours
        .write_order(HOST, &Order::default(), None)
        .await
        .unwrap();
    let second = ours.write_order(HOST, &order(), first).await.unwrap();
    let (read, version) = ours.order(HOST).await.unwrap().unwrap();
    assert_eq!((read, Some(version)), (order(), second));
    assert!(
        ours.write_account(&key, &account(), None)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        ours.add_certificate(&key, HOST, &certificate(), 0)
            .await
            .unwrap(),
        1
    );
    let now = ours.make_current(HOST, 1, None).await.unwrap();
    assert_eq!(ours.current(HOST).await.unwrap(), now.map(|v| (1, v)));
}

/// Somebody else writes between the two: what is there is not ours, though ours was there.
#[tokio::test]
async fn a_write_that_another_replaced_is_not_taken_for_ours() {
    let key = SecretsKey::generate().unwrap();
    let (store, theirs) = bucket_of(std::slice::from_ref(&key));
    let by_other = Order {
        failures: 9,
        ..order()
    };
    let other = Account {
        directory: "https://other.test/directory".into(),
        ..account()
    };
    let twice = Arc::new(SendsTwice {
        store,
        between: Some((theirs.clone(), key.clone(), by_other.clone(), other.clone())),
    });
    let ours = CertificateStore::new(twice, "/prod/", "acme", "shop", vec![key.clone()]);
    // Created, and in place of a version.
    for _ in 0..2 {
        let from = theirs.order(HOST).await.unwrap().map(|(_, v)| v);
        let done = ours.write_order(HOST, &order(), from).await.unwrap();
        assert_eq!(done, None);
        assert_eq!(theirs.order(HOST).await.unwrap().unwrap().0, by_other);
        let from = theirs.account().await.unwrap().map(|(_, v)| v);
        let done = ours.write_account(&key, &account(), from).await.unwrap();
        assert_eq!(done, None);
        let (read, _) = theirs.account().await.unwrap().unwrap();
        assert_eq!(read, other);
        let from = theirs.current(HOST).await.unwrap().map(|(_, v)| v);
        assert_eq!(ours.make_current(HOST, 1, from).await.unwrap(), None);
        assert_eq!(theirs.current(HOST).await.unwrap().unwrap().0, 7);
    }
}
