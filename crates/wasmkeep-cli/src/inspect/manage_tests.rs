use super::*;
use futures_util::stream::BoxStream;
use object_store::{ObjectStoreExt, memory::InMemory};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering::SeqCst},
};
use std::time::Duration;

const CURRENT: &str = "p/apps/t/a/current";
const DRAIN: &str = "p/control/drain/a";
const PREVIEW: &str = "/preview";
const CONFIRM: &str = "/confirm";

#[derive(Debug, Default)]
struct Bucket {
    inner: InMemory,
    writes: Mutex<Vec<String>>,
    refuse_all: bool,
    refuse_history: bool,
    race: bool,
    /// What another does right before this drain is written.
    meanwhile: Option<&'static str>,
    lose: bool,
    blind: AtomicBool,
    lose_read: bool,
    reject: bool,
}

fn lost() -> object_store::Error {
    object_store::Error::Generic {
        store: "test",
        source: "private-provider-token".into(),
    }
}
impl std::fmt::Display for Bucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("test")
    }
}
type Stream<T> = BoxStream<'static, object_store::Result<T>>;
#[async_trait::async_trait]
impl ObjectStore for Bucket {
    async fn put_opts(
        &self,
        key: &Key,
        body: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        assert!(!self.refuse_all);
        self.writes.lock().unwrap().push(key.to_string());
        if key.as_ref().starts_with("p/changes/") {
            assert_eq!(opts.mode, object_store::PutMode::Create);
            if self.refuse_history {
                return Err(lost());
            }
        }
        if key.as_ref() == CURRENT {
            assert!(matches!(opts.mode, object_store::PutMode::Update(_)));
            if self.race {
                self.seed(CURRENT, "winner 8 3\n").await;
            }
        }
        if key.as_ref() == DRAIN && self.reject {
            return Err(lost());
        }
        if key.as_ref() == DRAIN {
            match self.meanwhile {
                Some("drains b") => self.seed("p/control/drain/b", "").await,
                Some("restarts a") => self.beat("a", "feed", "t/a", "serving").await,
                _ => {}
            }
        }
        let result = self.inner.put_opts(key, body, opts).await?;
        if self.lose && matches!(key.as_ref(), CURRENT | DRAIN) {
            self.blind.store(self.lose_read, SeqCst);
            return Err(lost());
        }
        Ok(result)
    }
    async fn put_multipart_opts(
        &self,
        _: &Key,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        panic!("multipart")
    }
    async fn get_opts(
        &self,
        key: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if self.blind.load(SeqCst) && matches!(key.as_ref(), CURRENT | DRAIN) {
            return Err(lost());
        }
        self.inner.get_opts(key, opts).await
    }
    fn delete_stream(&self, keys: Stream<Key>) -> Stream<Key> {
        assert!(!self.refuse_all);
        self.writes.lock().unwrap().push("DELETE".into());
        self.inner.delete_stream(keys)
    }
    fn list(&self, p: Option<&Key>) -> Stream<object_store::ObjectMeta> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        a: &Key,
        b: &Key,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        assert!(!self.refuse_all);
        self.writes.lock().unwrap().push(b.to_string());
        self.inner.copy_opts(a, b, o).await
    }
}
impl Bucket {
    async fn seed(&self, key: &str, body: &str) {
        self.inner
            .put(&Key::from(key), body.to_owned().into())
            .await
            .unwrap();
    }
    async fn beat(&self, id: &str, instance: &str, app: &str, state: &str) {
        self.seed(&format!("p/nodes/{id}"),&format!("wasmkeep-node 3\nlive {instance}\n{}\n{id}\nhttp://node\n{}\n{app}\n\n\n{state}\n\ntake multi-app process=one\n",crate::status::now_ms(),wasmkeep_cluster::VERSION)).await;
    }
    async fn fixtures(&self) {
        for id in ["a", "b", "c"] {
            self.beat(id, "beef", "t/a", "serving").await;
        }
        let floor = wasmkeep_cluster::app_format::floor::encode(
            wasmkeep_cluster::upgrade::this_minor().unwrap(),
        );
        self.inner
            .put(&"p/formats/t/a/floor".into(), floor.into())
            .await
            .unwrap();
        self.seed(CURRENT, "v2 7 3\n").await;
        self.seed(
            "p/apps/t/a/v2/manifest",
            "wasmkeep-manifest 3\nprevious v1\nclass room new\nfront main new\n",
        )
        .await;
        self.seed(
            "p/apps/t/a/v1/manifest",
            "wasmkeep-manifest 2\nclass room old\naccess room internal\n",
        )
        .await;
        self.seed("p/apps/t/a/v1/room.wasm", "test").await;
    }
    async fn body(&self, key: &str) -> String {
        String::from_utf8(
            self.inner
                .get(&Key::from(key))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap()
    }
    fn untouched(&self) {
        assert!(self.writes.lock().unwrap().is_empty());
    }
}

#[derive(Default)]
struct Answers {
    answer: Option<String>,
    delay: bool,
    seen: Mutex<Vec<String>>,
}
#[async_trait::async_trait]
impl manage::Prompt for Answers {
    async fn read(&self, words: &str, _: &str) -> Option<String> {
        self.seen.lock().unwrap().push(words.into());
        if self.delay {
            std::future::pending::<()>().await;
        }
        self.answer.clone()
    }
}
fn session(bucket: Arc<Bucket>, answer: Option<Arc<Answers>>) -> Arc<State> {
    Arc::new(State {
        manage: answer.map(|prompt| {
            use clap::Parser;
            let cli = crate::Cli::try_parse_from([
                "wasmkeep",
                "--operator",
                "Lee",
                "inspect",
                "--manage",
                "--app",
                "t/a",
            ])
            .unwrap();
            let crate::Command::Inspect(args) = cli.command else {
                panic!("expected inspect")
            };
            manage::Manager::new(bucket.clone(), args.record, prompt)
        }),
        store: bucket,
        prefix: "p".into(),
        bucket: "s3://private-provider-token/p".into(),
        app: ("t".into(), "a".into()),
        keys: vec![],
        token: Token::new().unwrap(),
        bootstrap: Mutex::new(Some(Token::new().unwrap())),
        address: "127.0.0.1:1234".parse().unwrap(),
        work: Arc::new(tokio::sync::Semaphore::new(1)),
        warned: Default::default(),
    })
}
fn answering(line: &str) -> Arc<Answers> {
    Arc::new(Answers {
        answer: Some(line.into()),
        ..Default::default()
    })
}
fn request(state: &State, path: &str, input: &Value) -> Request<Full<Bytes>> {
    Request::post(path)
        .header("host", state.address.to_string())
        .header("origin", format!("http://{}", state.address))
        .header("authorization", format!("Bearer {}", state.token.0))
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(input.to_string())))
        .unwrap()
}
async fn send(state: &Arc<State>, req: Request<Full<Bytes>>) -> (StatusCode, String) {
    let reply = handle(req, state.clone()).await.unwrap();
    let code = reply.status();
    let text = String::from_utf8(
        reply
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(!text.contains("private-provider-token"), "{text}");
    (code, text)
}
async fn call(state: &Arc<State>, path: &str, input: &Value) -> Value {
    let (code, body) = send(state, request(state, path, input)).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    serde_json::from_str(&body).unwrap()
}
async fn refused(state: &Arc<State>, path: &str, input: &Value) -> String {
    let (code, body) = send(state, request(state, path, input)).await;
    assert!(code.is_client_error(), "{body}");
    body
}
fn drain() -> Value {
    json!({"action":"drain","node":"a"})
}
fn rollback() -> Value {
    json!({"action":"rollback"})
}
async fn preview(state: &Arc<State>, mut input: Value) -> Value {
    let view = call(state, PREVIEW, &input).await;
    input["id"] = view["id"].clone();
    input
}

#[tokio::test]
async fn read_only_has_no_change_routes_or_writes() {
    let bucket = Arc::new(Bucket {
        refuse_all: true,
        ..Default::default()
    });
    bucket.fixtures().await;
    let state = session(bucket.clone(), None);
    for path in [PREVIEW, CONFIRM] {
        assert_eq!(
            send(&state, request(&state, path, &drain())).await.0,
            StatusCode::NOT_FOUND
        );
    }
    let reply = handle(request(&state, "/api", &json!({"op":"status"})), state)
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    bucket.untouched();
}

#[tokio::test]
async fn both_posts_require_exact_unique_headers() {
    let bucket = Arc::new(Bucket::default());
    bucket.fixtures().await;
    let state = session(bucket.clone(), Some(answering("a\n")));
    let confirm = preview(&state, drain()).await;
    for (path, input) in [(PREVIEW, drain()), (CONFIRM, confirm)] {
        for key in ["authorization", "host", "origin", "content-type"] {
            for how in 0..3 {
                let mut req = request(&state, path, &input);
                match how {
                    0 => {
                        req.headers_mut().remove(key);
                    }
                    1 => {
                        req.headers_mut().insert(key, "other".parse().unwrap());
                    }
                    _ => {
                        let same = req.headers()[key].clone();
                        req.headers_mut().append(key, same);
                    }
                }
                assert!(
                    send(&state, req).await.0.is_client_error(),
                    "{path} {key} {how}"
                );
            }
        }
        let mut req = request(&state, path, &input);
        *req.method_mut() = hyper::Method::GET;
        assert!(send(&state, req).await.0.is_client_error());
    }
    bucket.untouched();
}

#[tokio::test]
async fn manage_cannot_browse_or_choose_a_path_or_flags() {
    let bucket = Arc::new(Bucket {
        refuse_all: true,
        ..Default::default()
    });
    bucket.fixtures().await;
    let state = session(bucket.clone(), Some(answering("a\n")));
    call(&state, "/api", &json!({"op":"status"})).await;
    for op in ["actors", "classes", "sql", "history"] {
        refused(
            &state,
            "/api",
            &json!({"op":op,"class":"room","actor":"one","sql":"SELECT 1"}),
        )
        .await;
    }
    for key in [
        "app",
        "bucket",
        "prefix",
        "path",
        "operator",
        "force",
        "allow_reopen",
        "allow_unrecorded",
        "node",
    ] {
        let mut input = rollback();
        input[key] = json!("a");
        refused(&state, PREVIEW, &input).await;
    }
    for id in [
        "absent",
        "../a",
        "<script>",
        "a\u{1b}[2J",
        "a\u{202e}",
        "a\"",
    ] {
        refused(&state, PREVIEW, &json!({"action":"undrain","node":id})).await;
    }
    bucket.untouched();
}

#[tokio::test(start_paused = true)]
async fn preview_is_bound_consumed_and_expires() {
    let bucket = Arc::new(Bucket::default());
    bucket.fixtures().await;
    let answers = answering("wrong\n");
    let state = session(bucket.clone(), Some(answers.clone()));
    let other = session(bucket.clone(), Some(answers.clone()));
    let first = preview(&state, drain()).await;
    preview(&other, drain()).await;
    refused(&other, CONFIRM, &first).await;
    for (key, value) in [("action", "undrain"), ("node", "b"), ("id", "fake")] {
        let mut bad = preview(&state, drain()).await;
        bad[key] = json!(value);
        refused(&state, CONFIRM, &bad).await;
    }
    let late = preview(&state, drain()).await;
    tokio::time::advance(Duration::from_secs(60)).await;
    refused(&state, CONFIRM, &late).await;
    assert!(answers.seen.lock().unwrap().is_empty());
    let valid = preview(&state, drain()).await;
    refused(&state, CONFIRM, &valid).await;
    refused(&state, CONFIRM, &valid).await;
    assert_eq!(answers.seen.lock().unwrap().len(), 1);
    bucket.untouched();
}

#[tokio::test(start_paused = true)]
async fn terminal_requires_exact_line_eof_timeout_and_exclusion() {
    let bucket = Arc::new(Bucket::default());
    bucket.fixtures().await;
    for answer in [None, Some("a"), Some("a \n"), Some("no\n")] {
        let state = session(
            bucket.clone(),
            Some(Arc::new(Answers {
                answer: answer.map(str::to_string),
                ..Default::default()
            })),
        );
        let confirm = preview(&state, drain()).await;
        refused(&state, CONFIRM, &confirm).await;
    }
    let state = session(
        bucket.clone(),
        Some(Arc::new(Answers {
            delay: true,
            ..Default::default()
        })),
    );
    let confirm = preview(&state, drain()).await;
    let start = tokio::time::Instant::now();
    let (why, _) = tokio::join!(refused(&state, CONFIRM, &confirm), async {
        tokio::task::yield_now().await;
        refused(&state, PREVIEW, &drain()).await
    });
    assert!(why.contains("60"));
    assert_eq!(start.elapsed(), Duration::from_secs(60));
    bucket.untouched();
}

#[tokio::test(start_paused = true)]
async fn only_management_expires_and_polls_do_not_renew_it() {
    let bucket = Arc::new(Bucket::default());
    let managed = session(bucket.clone(), Some(answering("a\n")));
    let reader = session(bucket.clone(), None);
    tokio::time::advance(Duration::from_secs(60)).await;
    for (s, ok) in [(&reader, true), (&managed, false)] {
        let boot = s.bootstrap.lock().unwrap().as_ref().unwrap().0.clone();
        let mut req = request(s, "/bootstrap", &json!({}));
        req.headers_mut()
            .insert("authorization", format!("Bearer {boot}").parse().unwrap());
        assert_eq!(send(s, req).await.0.is_success(), ok);
    }
    let state = session(bucket.clone(), Some(answering("a\n")));
    let status = json!({"op":"status"});
    tokio::time::advance(Duration::from_secs(599)).await;
    call(&state, "/api", &status).await;
    tokio::time::advance(Duration::from_secs(1)).await;
    refused(&state, "/api", &status).await;
    refused(&state, PREVIEW, &drain()).await;
    assert_eq!(
        handle(request(&reader, "/api", &status), reader)
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    bucket.untouched();
}

#[tokio::test]
async fn drain_rechecks_incarnation_app_and_two_serving_peers() {
    for change in [
        "restarted",
        "moved",
        "gone",
        "silent",
        "draining",
        "requested",
        "wrong-app",
    ] {
        let bucket = Arc::new(Bucket::default());
        bucket.fixtures().await;
        let state = session(bucket.clone(), Some(answering("a\n")));
        let confirm = preview(&state, drain()).await;
        bucket.untouched();
        match change {
            "restarted" => bucket.beat("a", "feed", "t/a", "serving").await,
            "moved" => bucket.beat("a", "beef", "t/other", "serving").await,
            "silent" => bucket.inner.delete(&"p/nodes/a".into()).await.unwrap(),
            "gone" => bucket.inner.delete(&"p/nodes/c".into()).await.unwrap(),
            "draining" => bucket.beat("c", "feed", "t/a", "draining").await,
            "requested" => bucket.seed("p/control/drain/c", "").await,
            _ => bucket.beat("c", "feed", "t/other", "serving").await,
        }
        refused(&state, CONFIRM, &confirm).await;
        assert!(bucket.inner.head(&DRAIN.into()).await.is_err(), "{change}");
        if !matches!(change, "restarted" | "silent") {
            let why = refused(&state, PREVIEW, &drain()).await;
            assert!(
                why.contains("cluster drain") && why.contains("two"),
                "{why}"
            );
        }
    }
}

/// Two operators drain a node each at the same moment, and both looks came before either
/// request: whoever writes last is told. So is who drains a node that just started again.
#[tokio::test]
async fn a_drain_looks_once_more_after_its_request() {
    for (meanwhile, says) in [
        (
            Some("drains b"),
            "Only 1 other live node takes actors of t/a now: c.",
        ),
        (Some("restarts a"), "a started again meanwhile"),
        (None, ""),
    ] {
        let bucket = Arc::new(Bucket {
            meanwhile,
            ..Default::default()
        });
        bucket.fixtures().await;
        let state = session(bucket.clone(), Some(answering("a\n")));
        let confirm = preview(&state, drain()).await;
        let reply = call(&state, CONFIRM, &confirm).await;
        let said = reply["message"].as_str().unwrap();
        assert!(said.starts_with("Drain requested for a."), "{said}");
        assert!(said.contains(says), "{said}");
        assert_eq!(said.contains("Undrain"), meanwhile.is_some(), "{said}");
        assert!(bucket.inner.head(&DRAIN.into()).await.is_ok());
    }
}

#[tokio::test]
async fn requested_then_undrain_without_peers_and_no_replay() {
    let bucket = Arc::new(Bucket {
        lose: true,
        ..Default::default()
    });
    bucket.fixtures().await;
    let answers = answering("a\n");
    let state = session(bucket.clone(), Some(answers.clone()));
    let view = call(&state, PREVIEW, &drain()).await;
    let words = view["words"].as_str().unwrap();
    for name in ["t/a", "b, c", "one", "Operator: Lee"] {
        assert!(words.contains(name), "{words}")
    }
    let mut input = drain();
    input["id"] = view["id"].clone();
    let result = call(&state, CONFIRM, &input).await;
    assert!(result.to_string().contains("requested"));
    assert_eq!(*answers.seen.lock().unwrap(), [words]);
    refused(&state, CONFIRM, &input).await;
    let writes = bucket.writes.lock().unwrap().clone();
    assert!(writes[0].starts_with("p/changes/_cluster/"));
    assert!(
        bucket
            .body(&writes[0])
            .await
            .contains("operation cluster-drain\noperator Lee\nsource flag")
    );
    assert!(
        bucket
            .body(&format!("{}.end", writes[0]))
            .await
            .contains("outcome requested")
    );
    assert_eq!(writes.iter().filter(|w| w.as_str() == DRAIN).count(), 1);
    for id in ["b", "c"] {
        bucket
            .inner
            .delete(&Key::from(format!("p/nodes/{id}")))
            .await
            .unwrap();
    }
    let withdraw = preview(&state, json!({"action":"undrain","node":"a"})).await;
    call(&state, CONFIRM, &withdraw).await;
    assert!(bucket.inner.head(&DRAIN.into()).await.is_err());
}

#[tokio::test]
async fn no_unrecorded_change_or_reopening() {
    let bucket = Arc::new(Bucket {
        refuse_history: true,
        ..Default::default()
    });
    bucket.fixtures().await;
    for (action, name) in [(drain(), "a\n"), (rollback(), "t/a\n")] {
        let state = session(bucket.clone(), Some(answering(name)));
        let confirm = preview(&state, action).await;
        let why = refused(&state, CONFIRM, &confirm).await;
        assert!(why.contains("--allow-unrecorded"), "{why}");
        assert!(
            bucket
                .writes
                .lock()
                .unwrap()
                .iter()
                .all(|k| k.starts_with("p/changes/"))
        );
    }
    bucket
        .seed(
            "p/apps/t/a/v1/manifest",
            "wasmkeep-manifest 1\nclass room old\n",
        )
        .await;
    bucket
        .seed(
            "p/apps/t/a/v2/manifest",
            "wasmkeep-manifest 2\nprevious v1\nclass room new\naccess room internal\n",
        )
        .await;
    let state = session(bucket.clone(), Some(answering("t/a\n")));
    assert!(
        refused(&state, PREVIEW, &rollback())
            .await
            .contains("--allow-reopen")
    );
}

#[tokio::test]
async fn rollback_rechecks_before_intent_and_at_if_match() {
    for replacement in ["v2 8 3\n", "other 7 3\n", "winner 8 3\n"] {
        let race = replacement.starts_with("winner");
        let bucket = Arc::new(Bucket {
            race,
            ..Default::default()
        });
        bucket.fixtures().await;
        let state = session(bucket.clone(), Some(answering("t/a\n")));
        let confirm = preview(&state, rollback()).await;
        if !race {
            bucket.seed(CURRENT, replacement).await;
        }
        let why = refused(&state, CONFIRM, &confirm).await;
        // A current version without its files is not a deploy.
        let said = why.contains("Another deploy");
        assert_eq!(said, !replacement.starts_with("other"), "{why}");
        assert_eq!(bucket.body(CURRENT).await, replacement);
        if !race {
            bucket.untouched();
        } else {
            assert!(bucket.writes.lock().unwrap().iter().any(|w| w == CURRENT));
        }
    }
}

#[tokio::test]
async fn lost_switch_reply_is_read_back_never_repeated() {
    for lose_read in [false, true] {
        let bucket = Arc::new(Bucket {
            lose: true,
            lose_read,
            ..Default::default()
        });
        bucket.fixtures().await;
        let state = session(bucket.clone(), Some(answering("t/a\n")));
        let view = call(&state, PREVIEW, &rollback()).await;
        bucket.untouched();
        let words = view["words"].as_str().unwrap();
        for part in [
            "v2",
            "deploy 7",
            "v1",
            "class room",
            "open -> internal",
            "front: removed",
        ] {
            assert!(words.contains(part), "{words}");
        }
        let mut confirm = rollback();
        confirm["id"] = view["id"].clone();
        let (_, body) = send(&state, request(&state, CONFIRM, &confirm)).await;
        assert!(
            body.contains(if lose_read { "unknown" } else { "Rolled back" }),
            "{body}"
        );
        let writes = bucket.writes.lock().unwrap().clone();
        assert_eq!(writes.iter().filter(|w| w.as_str() == CURRENT).count(), 1);
        assert!(writes[0].starts_with("p/changes/t/a/"));
        let intent = bucket.body(&writes[0]).await;
        assert!(intent.contains("copy_of v1") && intent.contains("sequence_from 7"));
        let outcome = bucket.body(&format!("{}.end", writes[0])).await;
        assert!(outcome.contains(if lose_read {
            "outcome unknown"
        } else {
            "outcome ok"
        }));
    }
}

#[test]
fn prompt_and_page_treat_bucket_text_as_data() {
    let hostile = "<script>\"'\u{1b}[2J\r\n\u{85}\u{202e}\u{2069}";
    let shown = manage::safe(hostile);
    assert!(shown.is_ascii() && !shown.chars().any(char::is_control));
    assert!(!PAGE.contains("innerHTML") && !PAGE.contains("insertAdjacentHTML"));
    assert!(PAGE.contains("textContent"));
}

#[tokio::test(start_paused = true)]
async fn progress_uses_only_fresh_beats_of_the_same_node() {
    let bucket = Arc::new(Bucket::default());
    bucket.fixtures().await;
    let state = session(bucket.clone(), Some(answering("a\n")));
    let confirm = preview(&state, drain()).await;
    call(&state, CONFIRM, &confirm).await;
    let progress = async || {
        call(&state, "/api", &json!({"op":"status"})).await["progress"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert!(progress().await.contains("requested"));
    tokio::time::advance(Duration::from_secs(61)).await;
    assert!(progress().await.contains("no progress"));
    for word in ["draining", "drained"] {
        bucket.beat("a", "beef", "t/a", word).await;
        assert!(progress().await.contains(word));
    }
    bucket.beat("a", "feed", "t/a", "drained").await;
    assert!(progress().await.contains("unknown"));
}

#[tokio::test]
async fn an_unanswered_request_is_never_called_failed() {
    for reject in [false, true] {
        let bucket = Arc::new(Bucket {
            reject,
            lose: true,
            lose_read: true,
            ..Default::default()
        });
        bucket.fixtures().await;
        let state = session(bucket.clone(), Some(answering("a\n")));
        let confirm = preview(&state, drain()).await;
        let why = refused(&state, CONFIRM, &confirm).await;
        assert!(
            why.contains(if reject { "not in effect" } else { "unknown" }),
            "{why}"
        );
        let intent = bucket.writes.lock().unwrap()[0].clone();
        let outcome = bucket.body(&format!("{intent}.end")).await;
        // A request without an answer can land after the look.
        assert!(outcome.contains("outcome unknown"), "{outcome}");
    }
}

#[tokio::test]
async fn the_command_says_what_the_bucket_answered() {
    use clap::Parser;
    let bucket = Arc::new(Bucket {
        reject: true,
        ..Default::default()
    });
    let cli = crate::Cli::try_parse_from(["wasmkeep", "inspect", "--app", "t/a"]).unwrap();
    let crate::Command::Inspect(args) = cli.command else {
        panic!("expected inspect")
    };
    let store: Arc<dyn ObjectStore> = bucket;
    let ids = ["a".to_owned()];
    let change = crate::cluster_cmd::drain_change(&args.record, &store, "p", &ids, true);
    let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(store, "p".to_owned());
    let e = crate::cluster_cmd::drain_node(&keys, "a", true, &change)
        .await
        .unwrap_err();
    assert!(!e.to_string().contains("private-provider-token"), "{e}");
    assert!(format!("{e:?}").contains("private-provider-token"), "{e:?}");
}

#[tokio::test]
async fn hostile_bucket_fields_cannot_rewrite_confirmation() {
    let bucket = Arc::new(Bucket::default());
    bucket.fixtures().await;
    let bad = "<script>\"'\u{1b}[2J\u{202e}";
    bucket.beat(bad, "beef", "t/a", "serving").await;
    bucket.seed("p/nodes/a",&format!("wasmkeep-node 3\nlive beef\n{}\na\nhttp://node\n{bad}\nt/a\n\n\nserving\n\ntake multi-app process={bad}\n",crate::status::now_ms())).await;
    bucket
        .seed(
            "p/apps/t/a/v2/manifest",
            &format!("wasmkeep-manifest 1\nprevious {bad}\nclass room new\n"),
        )
        .await;
    bucket
        .seed(
            &format!("p/apps/t/a/{bad}/manifest"),
            "wasmkeep-manifest 1\nclass room old\n",
        )
        .await;
    let answers = answering("no\n");
    let state = session(bucket.clone(), Some(answers.clone()));
    for input in [drain(), rollback()] {
        let confirm = preview(&state, input).await;
        refused(&state, CONFIRM, &confirm).await;
    }
    let seen = answers.seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    for words in seen.iter() {
        assert!(
            words.is_ascii() && !words.chars().any(|c| c.is_control() && c != '\n'),
            "{words:?}"
        );
    }
    bucket.untouched();
}

#[test]
fn page_uses_only_text_for_previews_and_exposes_actions_in_management_mode() {
    assert!(PAGE.contains("if(managing)") && PAGE.contains("if(managing && a.app===selectedApp)"));
    for word in [
        "'Drain'",
        "'Undrain'",
        "'Roll back'",
        "'Confirm'",
        "'/preview'",
        "'/confirm'",
        "view.words",
    ] {
        assert!(PAGE.contains(word), "{word}");
    }
    assert!(!PAGE.contains("outerHTML") && !PAGE.contains("document.write"));
}

#[tokio::test]
async fn undrain_does_not_depend_on_peers_but_still_needs_the_same_live_instance() {
    let bucket = Arc::new(Bucket::default());
    bucket.fixtures().await;
    bucket.seed(DRAIN, "").await;
    let state = session(bucket.clone(), Some(answering("a\n")));
    let action = json!({"action":"undrain","node":"a"});
    let first = preview(&state, action.clone()).await;
    bucket.beat("a", "ffff", "t/a", "drained").await;
    refused(&state, CONFIRM, &first).await;
    assert!(bucket.inner.head(&DRAIN.into()).await.is_ok());
    let second = preview(&state, action).await;
    bucket.inner.delete(&"p/nodes/b".into()).await.unwrap();
    bucket.inner.delete(&"p/nodes/c".into()).await.unwrap();
    call(&state, CONFIRM, &second).await;
    assert!(bucket.inner.head(&DRAIN.into()).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn session_starts_on_exchange_and_preview_renews_activity() {
    let bucket = Arc::new(Bucket::default());
    bucket.fixtures().await;
    let state = session(bucket.clone(), Some(answering("a\n")));
    tokio::time::advance(Duration::from_secs(59)).await;
    let boot = state.bootstrap.lock().unwrap().as_ref().unwrap().0.clone();
    let mut req = request(&state, "/bootstrap", &json!({}));
    req.headers_mut()
        .insert("authorization", format!("Bearer {boot}").parse().unwrap());
    let (status, text) = send(&state, req).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_str::<Value>(&text).unwrap()["manage"],
        true
    );
    tokio::time::advance(Duration::from_secs(599)).await;
    preview(&state, drain()).await;
    tokio::time::advance(Duration::from_secs(599)).await;
    call(&state, "/api", &json!({"op":"status"})).await;
    bucket.untouched();
}

#[tokio::test]
async fn changing_the_manifest_alone_invalidates_the_rollback() {
    let bucket = Arc::new(Bucket::default());
    bucket.fixtures().await;
    let state = session(bucket.clone(), Some(answering("t/a\n")));
    let confirm = preview(&state, rollback()).await;
    bucket
        .seed(
            "p/apps/t/a/v1/manifest",
            "wasmkeep-manifest 2\nclass room different\naccess room internal\n",
        )
        .await;
    refused(&state, CONFIRM, &confirm).await;
    bucket.untouched();
}

#[tokio::test]
async fn missing_identity_or_stale_heartbeat_cannot_authorize_a_change() {
    let bucket = Arc::new(Bucket {
        refuse_all: true,
        ..Default::default()
    });
    bucket.fixtures().await;
    let state = session(bucket.clone(), Some(answering("a\n")));
    for instance in ["", "-", " "] {
        bucket.beat("a", instance, "t/a", "serving").await;
        refused(&state, PREVIEW, &drain()).await;
        refused(&state, PREVIEW, &json!({"action":"undrain","node":"a"})).await;
    }
    bucket.seed("p/nodes/a","wasmkeep-node 3\nlive beef\n1\na\nhttp://a\n0.29.0\nt/a\n\n\nserving\n\ntake multi-app\n").await;
    refused(&state, PREVIEW, &drain()).await;
    bucket.untouched();
}
