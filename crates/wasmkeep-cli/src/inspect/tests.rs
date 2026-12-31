use super::*;

#[test]
fn token_missing_wrong_and_constant_time() {
    let token = Token::new().unwrap();
    assert!(!token.accepts(None));
    assert!(!token.accepts(Some(&"0".repeat(64))));
    assert!(token.accepts(Some(&token.0)));
    assert!(include_str!("mod.rs").contains(".ct_eq("));
}

#[test]
fn host_and_bind_are_strict() {
    let address = "127.0.0.1:8765".parse().unwrap();
    assert!(valid_host(Some("127.0.0.1:8765"), address));
    for host in [
        None,
        Some("localhost:8765"),
        Some("evil.test:8765"),
        Some("127.0.0.1:80"),
    ] {
        assert!(!valid_host(host, address));
    }
    assert!(check_bind("127.0.0.1:0".parse().unwrap()).is_ok());
    assert!(check_bind("[::1]:0".parse().unwrap()).is_ok());
    assert!(check_bind("0.0.0.0:0".parse().unwrap()).is_err());
    assert!(check_bind("127.0.0.2:0".parse().unwrap()).is_err());
}

#[test]
fn listing_pages_have_no_gaps() {
    let names: Vec<_> = (0..123).map(|i| format!("actor{i:03}")).collect();
    let first = page(names.clone(), None);
    assert_eq!(first["items"].as_array().unwrap().len(), 50);
    let second = page(names.clone(), first["next"].as_str());
    assert_eq!(second["items"][0], "actor050");
    let third = page(names, second["next"].as_str());
    assert_eq!(third["items"].as_array().unwrap().len(), 23);
    assert!(third["next"].is_null());
}

#[test]
fn embedded_page_has_no_external_urls() {
    assert!(!PAGE.is_empty());
    for pattern in ["http:", "https:", "src=\"//", "href=\"//"] {
        assert!(!PAGE.contains(pattern));
    }
    assert!(PAGE.contains("Read-only SQL"));
}

#[test]
fn sql_denies_writes_and_bounds_results_and_work() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("CREATE TABLE data (value); INSERT INTO data VALUES (1)")
        .unwrap();
    drop(conn);
    assert!(query(&path, "INSERT INTO data VALUES (2)").is_err());
    assert!(query(&path, "SELECT * FROM data").is_ok());
    assert!(query(&path, "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<10001) SELECT x FROM n").is_err());
    assert!(query(&path, "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<40) SELECT zeroblob(900000) FROM n").is_err());
    assert!(
        query(
            &path,
            "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n) SELECT sum(x) FROM n"
        )
        .is_err()
    );
}

#[tokio::test]
async fn http_authentication_covers_page_api_and_assets() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let token = Token::new().unwrap();
            let secret = token.0.clone();
            let state = Arc::new(State {
                store: Arc::new(object_store::memory::InMemory::new()),
                prefix: String::new(),
                bucket: "memory".into(),
                app: ("t".into(), "a".into()),
                keys: Vec::new(),
                bootstrap: std::sync::Mutex::new(Some(Token(secret.clone()))),
                token: Token::new().unwrap(),
                address,
                work: Arc::new(tokio::sync::Semaphore::new(1)),
                manage: None,
                warned: Default::default(),
            });
            let server = tokio::task::spawn_local(async move {
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    let state = state.clone();
                    tokio::task::spawn_local(async move {
                        let service = service_fn(move |r| handle(r, state.clone()));
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                            .await;
                    });
                }
            });
            let client = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap();
            let base = format!("http://{address}");
            for path in ["/", "/api", "/favicon.ico"] {
                for authorization in ["", "Bearer incorrect"] {
                    let r = client
                        .get(format!("{base}{path}"))
                        .header("authorization", authorization)
                        .send()
                        .await
                        .unwrap();
                    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
                    assert_eq!(r.headers()["cache-control"], "no-store");
                    assert!(!r.headers().contains_key("access-control-allow-origin"));
                }
            }
            let cookie_only = client
                .get(&base)
                .header("cookie", format!("wasmkeep_inspect={secret}"))
                .send()
                .await
                .unwrap();
            assert_eq!(cookie_only.status(), StatusCode::UNAUTHORIZED);
            let r = client
                .get(format!("{base}/?token={secret}"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK);
            assert!(!r.headers().contains_key("set-cookie"));
            assert_eq!(r.text().await.unwrap(), PAGE);
            let exchange = client
                .post(format!("{base}/bootstrap"))
                .bearer_auth(&secret)
                .send()
                .await
                .unwrap();
            assert_eq!(exchange.status(), StatusCode::OK);
            assert!(!exchange.headers().contains_key("set-cookie"));
            let session: Value = serde_json::from_slice(&exchange.bytes().await.unwrap()).unwrap();
            let secret = session["bearer"].as_str().unwrap();
            let r = client
                .get(&base)
                .bearer_auth(secret)
                .header("Host", "rebind.example:80")
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::FORBIDDEN);
            let r = client
                .get(&base)
                .bearer_auth(secret)
                .header("Origin", "https://evil.example")
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::BAD_REQUEST);
            let r = client
                .post(format!("{base}/api"))
                .bearer_auth(secret)
                .header("Content-Type", "application/json")
                .body(r#"{"op":"classes"}"#)
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK);
            let refused = client
                .post(format!("{base}/api"))
                .bearer_auth(secret)
                .header("Content-Type", "application/json")
                .body(r#"{"op":"drain","node":"a","class":"room","actor":"one"}"#)
                .send()
                .await
                .unwrap();
            assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
            server.abort();
        })
        .await;
}

#[tokio::test]
async fn bucket_listing_pages_are_scoped_to_app_and_class() {
    use object_store::ObjectStoreExt;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    for i in 0..123 {
        let key = Key::from(format!("state/t/a/actors/room/actor{i:03}/wal/1-1-0.ltx"));
        store.put(&key, Bytes::new().into()).await.unwrap();
    }
    store
        .put(
            &Key::from("state/t/other/actors/hidden/a/wal/1-1-0.ltx"),
            Bytes::new().into(),
        )
        .await
        .unwrap();
    let state = State {
        store,
        prefix: String::new(),
        bucket: "memory".into(),
        app: ("t".into(), "a".into()),
        keys: Vec::new(),
        token: Token::new().unwrap(),
        bootstrap: std::sync::Mutex::new(Some(Token::new().unwrap())),
        address: "127.0.0.1:1".parse().unwrap(),
        work: Arc::new(tokio::sync::Semaphore::new(1)),
        manage: None,
        warned: Default::default(),
    };
    let call = async |input| {
        api(
            &state,
            input,
            state.work.clone().acquire_owned().await.unwrap(),
        )
        .await
        .unwrap()
    };
    state
        .store
        .put(
            &Key::from("state/t/a/actors/_jobs/nightly/wal/1-1-0.ltx"),
            Bytes::new().into(),
        )
        .await
        .unwrap();
    let classes = call(json!({"op":"classes"})).await;
    assert_eq!(classes["items"], json!(["_jobs", "room"]));
    assert_eq!(
        call(json!({"op":"actors","class":"_jobs"})).await["items"],
        json!(["nightly"])
    );
    let first = call(json!({"op":"actors","class":"room"})).await;
    let second = call(json!({"op":"actors","class":"room","after":first["next"]})).await;
    let third = call(json!({"op":"actors","class":"room","after":second["next"]})).await;
    assert_eq!(first["items"].as_array().unwrap().len(), 50);
    assert_eq!(second["items"][0], "actor050");
    assert_eq!(third["items"].as_array().unwrap().len(), 23);
    assert!(third["next"].is_null());
}

#[tokio::test]
async fn sql_and_history_use_verified_bucket_replay() {
    use object_store::ObjectStoreExt;
    use wasmkeep_storage::{StateDir, Storage, StorageConfig};
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::new(
        StorageConfig::new(dir.path()),
        StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "t".into(),
        },
    );
    let mut db = storage.open("room", "a% b").unwrap();
    db.exec("CREATE TABLE items(n INTEGER)", &[]).unwrap();
    db.exec("INSERT INTO items VALUES(42)", &[]).unwrap();
    db.start_capture().unwrap();
    let snapshot = db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let root = StateRoot::new("prefix", "t", "a");
    let snapshot_key =
        wasmkeep_cluster::replication::snapshot_key(wasmkeep_cluster::replication::SegmentId {
            generation: 1,
            txid: 1,
        });
    for address in ["room/a%25%20b", "_jobs/nightly"] {
        store
            .put(
                &Key::from(format!(
                    "{}/{snapshot_key}",
                    root.bucket_key(Family::History, address)
                )),
                snapshot.clone().into(),
            )
            .await
            .unwrap();
    }
    let state = State {
        store,
        prefix: "prefix".into(),
        bucket: "memory".into(),
        app: ("t".into(), "a".into()),
        keys: Vec::new(),
        token: Token::new().unwrap(),
        bootstrap: std::sync::Mutex::new(Some(Token::new().unwrap())),
        address: "127.0.0.1:1".parse().unwrap(),
        work: Arc::new(tokio::sync::Semaphore::new(1)),
        manage: None,
        warned: Default::default(),
    };
    let call = async |input| {
        api(
            &state,
            input,
            state.work.clone().acquire_owned().await.unwrap(),
        )
        .await
    };
    let job = call(json!({"op":"history","class":"_jobs","actor":"nightly"}))
        .await
        .unwrap();
    assert_eq!(job["head"]["txid"], 1);
    let rows =
        call(json!({"op":"sql","class":"_jobs","actor":"nightly","sql":"SELECT n FROM items"}))
            .await
            .unwrap();
    assert_eq!(rows["rows"], json!([["42"]]));
    let actors = call(json!({"op":"actors","class":"room"})).await.unwrap();
    assert_eq!(actors["items"], json!(["a%25%20b"]));
    let history = call(json!({"op":"history","class":"room","actor":"a%25%20b"}))
        .await
        .unwrap();
    assert_eq!(history["head"]["txid"], 1);
    assert_eq!(history["retained_objects"], 1);
    let rows =
        call(json!({"op":"sql","class":"room","actor":"a%25%20b","sql":"SELECT n FROM items"}))
            .await
            .unwrap();
    assert_eq!(rows["rows"], json!([["42"]]));
    assert!(
        call(json!({"op":"sql","class":"room","actor":"a%25%20b","sql":"DELETE FROM items"}))
            .await
            .is_err()
    );
}

#[test]
fn csp_authenticates_embedded_script() {
    let r = response(StatusCode::OK, "text/html", PAGE);
    let csp = r.headers()["content-security-policy"].to_str().unwrap();
    assert!(!csp.contains("script-src 'unsafe-inline'"));
    use base64::Engine;
    use sha2::{Digest, Sha256};
    let script = PAGE
        .split_once("<script>")
        .unwrap()
        .1
        .split_once("</script>")
        .unwrap()
        .0;
    let hash = base64::engine::general_purpose::STANDARD.encode(Sha256::digest(script));
    assert!(csp.contains(&format!("script-src 'sha256-{hash}'")));
    assert!(PAGE.contains("history.replaceState"));
    assert!(!PAGE.contains("document.cookie"));
    assert!(!PAGE.contains("localStorage"));
    assert!(PAGE.contains("credentials:'omit'"));
}
#[tokio::test]
async fn bootstrap_cannot_be_reused() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let token = Token::new().unwrap();
            let secret = token.0.clone();
            let state = Arc::new(State {
                store: Arc::new(object_store::memory::InMemory::new()),
                prefix: String::new(),
                bucket: "memory".into(),
                app: ("t".into(), "a".into()),
                keys: Vec::new(),
                bootstrap: std::sync::Mutex::new(Some(Token(secret.clone()))),
                token: Token::new().unwrap(),
                address,
                work: Arc::new(tokio::sync::Semaphore::new(1)),
                manage: None,
                warned: Default::default(),
            });
            let server = tokio::task::spawn_local(async move {
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    let state = state.clone();
                    tokio::task::spawn_local(async move {
                        let service = service_fn(move |r| handle(r, state.clone()));
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                            .await;
                    });
                }
            });
            let client = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap();
            let base = format!("http://{address}");
            for path in ["/", "/api", "/favicon.ico"] {
                for authorization in ["", "Bearer incorrect"] {
                    let r = client
                        .get(format!("{base}{path}"))
                        .header("authorization", authorization)
                        .send()
                        .await
                        .unwrap();
                    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
                    assert_eq!(r.headers()["cache-control"], "no-store");
                    assert!(!r.headers().contains_key("access-control-allow-origin"));
                }
            }
            let r = client
                .get(format!("{base}/?token={secret}"))
                .send()
                .await
                .unwrap();
            assert!(
                !r.headers().contains_key("set-cookie"),
                "no cookie can be stolen across ports"
            );
            let exchange = client
                .post(format!("{base}/bootstrap"))
                .bearer_auth(&secret)
                .send()
                .await
                .unwrap();
            assert_eq!(exchange.status(), StatusCode::OK);
            assert!(!exchange.headers().contains_key("set-cookie"));
            let reused = client
                .post(format!("{base}/bootstrap"))
                .bearer_auth(&secret)
                .send()
                .await
                .unwrap();
            assert_eq!(reused.status(), StatusCode::UNAUTHORIZED);
            server.abort();
        })
        .await;
}

#[tokio::test]
async fn excess_listing_is_reported() {
    use object_store::ObjectStoreExt;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    for i in 0..10_001 {
        store
            .put(
                &Key::from(format!("state/t/a/actors/room/a/{i}")),
                Bytes::new().into(),
            )
            .await
            .unwrap();
    }
    let state = State {
        store,
        prefix: String::new(),
        bucket: "memory".into(),
        app: ("t".into(), "a".into()),
        keys: Vec::new(),
        token: Token::new().unwrap(),
        bootstrap: std::sync::Mutex::new(None),
        address: "127.0.0.1:1".parse().unwrap(),
        work: Arc::new(tokio::sync::Semaphore::new(1)),
        manage: None,
        warned: Default::default(),
    };
    for op in ["classes", "actors", "history"] {
        let error = api(
            &state,
            json!({"op": op, "class": "room", "actor": "a"}),
            state.work.clone().acquire_owned().await.unwrap(),
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("listing exceeds 10000 object limit"),
            "{op}: {error}"
        );
    }
}

#[tokio::test]
async fn hostile_checksum_valid_snapshot_fails_inspect_and_export() {
    use object_store::ObjectStoreExt;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hostile.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("CREATE VIEW _wasmkeep_meta AS WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n) SELECT 'replaced' AS key, CAST(sum(x) AS TEXT) AS value FROM n").unwrap();
    let page_size: u32 = conn
        .query_row("PRAGMA page_size", [], |r| r.get(0))
        .unwrap();
    drop(conn);
    let capture = wasmkeep_storage::wal::WalCapture::start(&path, page_size).unwrap();
    let snapshot = capture.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let root = StateRoot::new("", "t", "a");
    let key =
        wasmkeep_cluster::replication::snapshot_key(wasmkeep_cluster::replication::SegmentId {
            generation: 1,
            txid: 1,
        });
    store
        .put(
            &Key::from(format!(
                "{}/{key}",
                root.bucket_key(Family::History, "room/a")
            )),
            snapshot.into(),
        )
        .await
        .unwrap();
    let state = State {
        store,
        prefix: String::new(),
        bucket: "memory".into(),
        app: ("t".into(), "a".into()),
        keys: Vec::new(),
        token: Token::new().unwrap(),
        bootstrap: std::sync::Mutex::new(None),
        address: "127.0.0.1:1".parse().unwrap(),
        work: Arc::new(tokio::sync::Semaphore::new(1)),
        manage: None,
        warned: Default::default(),
    };
    let started = std::time::Instant::now();
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        api(
            &state,
            json!({"op":"sql", "class":"room", "actor":"a", "sql":"SELECT 1"}),
            state.work.clone().acquire_owned().await.unwrap(),
        ),
    )
    .await
    .expect("inspect deadline")
    .unwrap_err();
    assert!(
        error.to_string().contains("host metadata schema"),
        "{error}"
    );
    // actor sql and actor export both use export_with_options before executing SQL.
    let actor = wasmkeep_runtime::ActorAddress::new("t", "room", "a").unwrap();
    for operation in ["actor-sql", "export"] {
        let output = dir.path().join(operation);
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            history::export_with_options(
                &state.store,
                &root,
                &actor,
                history::Point::Head,
                &output,
                history::Options {
                    max_bytes: 1 << 20,
                    tmpdir: None,
                    require_owner_match: false,
                    opener: None,
                },
            ),
        )
        .await
        .expect("export deadline")
        .unwrap_err();
        assert!(
            error.to_string().contains("host metadata schema"),
            "{operation}: {error}"
        );
        assert!(!output.exists());
    }
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
}

#[test]
fn launch_output_does_not_include_bootstrap_credentials() {
    let secret = "synthetic-bootstrap-for-output-contract";
    let mut output = Vec::new();
    let _launch = announce_inspector(
        "127.0.0.1:8765".parse().unwrap(),
        &Token(secret.into()),
        false,
        &mut output,
    )
    .unwrap();
    let output = String::from_utf8(output).unwrap();
    assert!(
        !output.contains(secret),
        "bootstrap credential must stay out of captured output"
    );
    assert!(!output.contains("?token="));
    assert!(output.contains("http://127.0.0.1:8765/"));
}

#[test]
fn launch_file_has_the_url_and_is_removed_on_drop() {
    for address in ["127.0.0.1:8765", "[::1]:8765"] {
        let secret = "synthetic-bootstrap-for-file-contract";
        let launch = announce_inspector(
            address.parse().unwrap(),
            &Token(secret.into()),
            false,
            Vec::new(),
        )
        .unwrap();
        let path = launch.file.path().to_path_buf();
        let directory = path.parent().unwrap().to_path_buf();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            format!("http://{address}/?token={secret}\n")
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
            assert_eq!(
                std::fs::metadata(&directory).unwrap().permissions().mode() & 0o777,
                0o700
            );
        }
        drop(launch);
        assert!(!path.exists());
        assert!(!directory.exists());
    }
}

use crate::sealed_app;

/// An app that is encrypted in the bucket (ADR 0051): a query takes its key,
/// the lists do not.
#[tokio::test]
async fn a_sealed_app_is_queried_with_its_key_alone() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_server::state_keys::Use;
    let dir = tempfile::tempdir().unwrap();
    let place = wasmkeep_storage::StateDir {
        dir: "actors".into(),
        scratch: "scratch".into(),
        tenant: "t".into(),
    };
    let storage =
        wasmkeep_storage::Storage::new(wasmkeep_storage::StorageConfig::new(dir.path()), place);
    let mut db = storage.open("room", "a").unwrap();
    db.exec("CREATE TABLE items AS SELECT 'the-patients-name' AS v", &[])
        .unwrap();
    db.start_capture().unwrap();
    let ltx = db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let root = StateRoot::new("", "t", "a");
    let object =
        wasmkeep_cluster::replication::snapshot_key(wasmkeep_cluster::replication::SegmentId {
            generation: 1,
            txid: 1,
        });
    let at = Key::from(root.bucket_key(Family::History, &format!("room/a/{object}")));
    store.put(&at, ltx.into()).await.unwrap();
    let (key, _) = sealed_app::secrets_key(dir.path(), "key");
    let (other, _) = sealed_app::secrets_key(dir.path(), "other");
    sealed_app::seal_app(&store, &root, &key, Use::SealedOnly).await;

    let mut state = State {
        store,
        prefix: String::new(),
        bucket: "memory".into(),
        app: ("t".into(), "a".into()),
        keys: Vec::new(),
        token: Token::new().unwrap(),
        bootstrap: std::sync::Mutex::new(None),
        address: "127.0.0.1:1".parse().unwrap(),
        work: Arc::new(tokio::sync::Semaphore::new(1)),
        manage: None,
        warned: Default::default(),
    };
    let ask = async |state: &State, op: &str| {
        let asked = json!({"op":op, "class":"room", "actor":"a", "sql":"SELECT v FROM items"});
        let permit = state.work.clone().acquire_owned().await.unwrap();
        api(state, asked, permit).await
    };
    let overview = ask(&state, "status").await.unwrap();
    assert_eq!(overview["apps"][0]["encryption"], "Encrypted");
    for given in [vec![], vec![other]] {
        state.keys = given;
        let e = ask(&state, "sql").await.unwrap_err().to_string();
        assert!(e.contains(key.id()) && e.contains("--secrets-key"), "{e}");
        assert!(!e.contains("the-patients-name"), "{e}");
        assert_eq!(ask(&state, "actors").await.unwrap()["items"][0], "a");
        assert_eq!(ask(&state, "history").await.unwrap()["head"]["txid"], 1);
    }
    state.keys = vec![key];
    let read = ask(&state, "sql").await.unwrap();
    assert_eq!(read["rows"][0][0], "the-patients-name");

    // One byte of it altered.
    let body = state.store.get(&at).await.unwrap().bytes().await.unwrap();
    let mut body = body.to_vec();
    body[100] ^= 1;
    state.store.put(&at, body.into()).await.unwrap();
    let e = ask(&state, "sql").await.unwrap_err().to_string();
    assert!(e.contains("corrupt history") && e.contains(&object), "{e}");
}

#[tokio::test]
async fn overview_pairs_deploy_and_bounds_history() {
    use object_store::ObjectStoreExt;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let state = State {
        store: wasmkeep_cli::verify::read_only(store.clone()),
        prefix: "p".into(),
        bucket: "memory".into(),
        app: ("acme".into(), "shop".into()),
        keys: Vec::new(),
        token: Token::new().unwrap(),
        bootstrap: std::sync::Mutex::new(None),
        address: "127.0.0.1:1".parse().unwrap(),
        work: Arc::new(tokio::sync::Semaphore::new(1)),
        manage: None,
        warned: Default::default(),
    };
    let put = async |key: &str, body: String| {
        store
            .put(&Key::from(format!("p/{key}")), body.into())
            .await
            .unwrap();
    };
    let now = crate::status::now_ms();
    for (id, age, process) in [("a", 0, "one"), ("b", 47000, "two"), ("c", 0, "one")] {
        let heartbeat = format!(
            "wasmkeep-node 3\nlive beef\n{}\n{id}\nhttp://{id}\n0.26.0\nacme/shop\n\n\nserving\n\n\
             take multi-app process={process}\n",
            now - age
        );
        put(&format!("nodes/{id}"), heartbeat).await;
    }
    put("apps/acme/shop/current", "v1 1 3\n".into()).await;
    put(
        "apps/acme/shop/v1/manifest",
        include_str!("../../../../scripts/mixed-version/manifest-11-tzif1").into(),
    )
    .await;
    for i in 0..12 {
        let ms = now - 100 + i;
        let id = format!("{i:016x}");
        let key = format!("changes/acme/shop/{ms:020}-{id}");
        let (who, outcome) = if i == 10 {
            ("mia", "ok")
        } else {
            ("lee", "failed")
        };
        let intent = format!(
            "wasmkeep-change 1\ntime {ms}\nrequest {id}\napp acme/shop\noperator {who}\n\
             machine local\ncli 0.26\nsource flag\noperation deploy\nversion_to v1\nsequence_to 1\n"
        );
        put(&key, intent).await;
        put(
            &format!("{key}.end"),
            format!("wasmkeep-change 1\ntime {ms}\noutcome {outcome}\n"),
        )
        .await;
    }
    let read = async || {
        api(
            &state,
            json!({"op":"status"}),
            state.work.clone().acquire_owned().await.unwrap(),
        )
        .await
        .unwrap()
    };
    let report = read().await;
    assert_eq!(report["summary"]["live"], 2);
    assert_eq!(report["cards"].as_array().unwrap().len(), 2);
    assert_eq!(report["cards"][0]["nodes"][0]["condition"], "Silent");
    let app = &report["apps"][0];
    assert_eq!(app["changes"].as_array().unwrap().len(), 10);
    assert_eq!(app["changes"][0]["outcome"], "failed");
    assert_eq!(app["deployment"]["operator"], "mia");
    assert_eq!(app["jobs"][0]["name"], "nightly");
    assert!(app["jobs"][0]["error"].is_string());
    assert_eq!(app["encryption"], "Plain");
    assert!(app["usage"]["requests"].is_null());
    let day = chrono::DateTime::from_timestamp_millis(now as i64)
        .unwrap()
        .date_naive();
    let start = day.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp();
    let mut usage =
        format!("wasmkeep-usage 1\nstart {start}\ninterval 300\nclosed 1\nsample {start}\n");
    for field in wasmkeep_server::metrics::USAGE_FIELDS {
        usage.push_str(&format!("{field} 17\n"));
    }
    put(&format!("usage/acme/shop/{day}/a-{:032x}", 1), usage).await;
    put(
        &format!("usage/acme/shop/{day}/b-{:032x}", 2),
        "broken".into(),
    )
    .await;
    scheduler(&store).await;
    let after = read().await;
    let app = &after["apps"][0];
    assert_eq!(app["usage"]["requests"], "17");
    assert_eq!(app["usage"]["partial"], true);
    assert_eq!(app["jobs"][0]["saved"]["status"], "204");
    assert_eq!(app["jobs"][0]["saved"]["next"], "1798531200000");
    put("apps/acme/shop/current", "v1 2 3\n".into()).await;
    let next = read().await;
    assert!(next["apps"][0]["deployment"].is_null());
    assert!(next["apps"][0]["jobs"][0]["saved"].is_null());
}

async fn scheduler(store: &Arc<dyn ObjectStore>) {
    use object_store::ObjectStoreExt;
    use wasmkeep_server::apps::{Manifest, jobs};
    use wasmkeep_storage::{SqlValue, StateDir, Storage, StorageConfig};
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::new(
        StorageConfig::new(dir.path()),
        StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "acme".into(),
        },
    );
    let mut db = storage.open("_jobs", "nightly").unwrap();
    let m = Manifest::decode(include_bytes!(
        "../../../../scripts/mixed-version/manifest-11-tzif1"
    ))
    .unwrap();
    let digest = jobs::definition_digest(Some((1, &m.jobs["nightly"], &m.zones["Etc/GMT+5"])));
    db.exec(
        "CREATE TABLE scheduler(id INTEGER PRIMARY KEY, form INTEGER, app TEXT, seq TEXT,
        encoding INTEGER, digest BLOB, paused INTEGER, next_ms INTEGER, last_kind TEXT,
        last_status INTEGER, last_finished_ms INTEGER, last_failed INTEGER)",
        &[],
    )
    .unwrap();
    db.exec("INSERT INTO scheduler VALUES(1,1,'shop','1',?,?,0,1798531200000,'success',204,1798502400123,0)",
        &[SqlValue::Integer(jobs::DIGEST_ENCODING),SqlValue::Blob(digest)]).unwrap();
    db.start_capture().unwrap();
    let snapshot = db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
    let key =
        wasmkeep_cluster::replication::snapshot_key(wasmkeep_cluster::replication::SegmentId {
            generation: 1,
            txid: 1,
        });
    store
        .put(
            &Key::from(format!("p/state/acme/shop/actors/_jobs/nightly/{key}")),
            snapshot.into(),
        )
        .await
        .unwrap();
}

#[test]
fn manage_is_opt_in_and_requires_terminal_and_history() {
    use clap::Parser;
    let parse = |extra: &[&str]| {
        let mut args = vec!["wasmkeep", "inspect", "--app", "acme/shop"];
        args.extend_from_slice(extra);
        let crate::Command::Inspect(args) = crate::Cli::try_parse_from(args).unwrap().command
        else {
            panic!("expected inspect")
        };
        args
    };
    assert!(!parse(&[]).manage);
    let args = parse(&["--manage", "--operator", "Lee"]);
    assert_eq!(args.record.inspector_operator().unwrap(), "Lee");
    assert!(args.validate(false).is_err());
    assert!(args.validate(true).is_ok());
    assert!(
        parse(&["--manage", "--allow-unrecorded"])
            .validate(true)
            .is_err()
    );
    assert!(
        parse(&["--manage", "--operator", "X\u{202e}"])
            .validate(true)
            .is_err()
    );
}
