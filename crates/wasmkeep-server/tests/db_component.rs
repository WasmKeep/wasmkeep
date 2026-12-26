//! The database that a release has as a component (`examples/patterns/db`, ADR 0029,
//! amendment of 2026-12-26): its schema comes from the clients. Lists that grow, that are a
//! beginning of what is applied, that branch and that fail; who may use it; and a client with
//! a list in front of a class that has its own, or that is older.
//!
//! The older class is a guest of `tests/guests/ts-released` (`npm ci && npm run build`);
//! skipped without it, or failed with `WASMKEEP_REQUIRE_LANGS=1`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::path::Path;

use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;
#[path = "support/skips.rs"]
mod skips;

struct Node {
    api: String,
    http: reqwest::Client,
    stop: tokio::sync::oneshot::Sender<()>,
    server: tokio::task::JoinHandle<Result<(), wasmkeep_server::Error>>,
}

impl Node {
    /// `db` with this configuration, and the test actor as `app` and `other`.
    async fn start(data: &Path, db: &[u8], config: &str) -> Self {
        let app = guests::build_guest("tests/guests/test-actor", "test_actor");
        let runtime = Runtime::new(&RuntimeConfig::default()).unwrap();
        let mut cfg = ActorConfig::new(data);
        let vars = wasmkeep_server::env::parse(config).unwrap();
        cfg.config.insert("db".into(), vars);
        let class = |name: &str, wasm: &[u8]| {
            (
                name.to_owned(),
                guests::compile(&runtime, wasm),
                wasm.to_vec(),
            )
        };
        let classes = vec![class("db", db), class("app", &app), class("other", &app)];
        let service = ActorService::new(runtime.clone(), cfg, classes).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api = format!("http://{}/actor", listener.local_addr().unwrap());
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(wasmkeep_server::serve(listener, service, async {
            let _ = stopped.await;
        }));
        let http = reqwest::Client::new();
        Self {
            api,
            http,
            stop,
            server,
        }
    }

    async fn stop(self) {
        drop(self.stop);
        self.server.await.unwrap().unwrap();
    }

    /// As `actor`, a client of `db/main` with these migrations: what it says.
    async fn ask(&self, actor: &str, list: &[&str], what: &str, sql: &str) -> String {
        let url = format!("{}/{actor}/db-client?do={what}", self.api);
        let body = [&[sql], list].concat().join("\u{1}");
        let answer = self.http.post(url).body(body).send().await.unwrap();
        answer.text().await.unwrap()
    }
}

const A: &str = "CREATE TABLE a (x INTEGER)";
const B: &str = "CREATE TABLE b (\n  x INTEGER\n)";
const C: &str = "ALTER TABLE a ADD COLUMN y INTEGER";
const COUNT: &str = "SELECT count(*) FROM a";

fn component() -> Vec<u8> {
    guests::build_guest("../../examples/patterns/db", "patterns_db")
}

#[tokio::test(flavor = "multi_thread")]
async fn the_clients_list_makes_the_schema() {
    let data = tempfile::tempdir().unwrap();
    let node = Node::start(data.path(), &component(), "").await;
    // Nobody has migrated: a client that knows of no list is told what is missing.
    let said = node.ask("app/a", &[], "query", COUNT).await;
    assert!(
        said.contains("no such table: a (no migration has been applied"),
        "{said}"
    );
    // The first request brings the list, and runs.
    assert_eq!(
        node.ask("app/a", &[A], "exec", "INSERT INTO a VALUES (1)")
            .await,
        "1"
    );
    assert_eq!(node.ask("app/a", &[A], "query", COUNT).await, "1");
    assert_eq!(node.ask("app/a", &[A], "migrate", "").await, "0");
    // A client without a list goes on as before, and is told nothing of migrations.
    assert_eq!(node.ask("app/a", &[], "query", COUNT).await, "1");
    let said = node
        .ask("app/a", &[], "query", "SELECT * FROM absent")
        .await;
    assert!(said.ends_with("no such table: absent"), "{said}");
    // New code, and old code beside it.
    assert_eq!(
        node.ask("other/n", &[A, B, C], "exec", "INSERT INTO a VALUES (2, 2)")
            .await,
        "1"
    );
    assert_eq!(node.ask("app/a", &[A], "query", COUNT).await, "2");
    node.stop().await;

    // Another instance reads what is applied. A list that parts from it is refused each time,
    // and the statement is named.
    let node = Node::start(data.path(), &component(), "").await;
    for _ in 0..2 {
        let said = node
            .ask("app/a", &[A, "CREATE TABLE b (y)"], "query", COUNT)
            .await;
        assert!(said.contains(r#"409: migration 1 (from 0) is another one here: they part at byte 16; from byte 0 on "CREATE TABLE b (\n  x INTEGER\n)" is applied, and the client has "CREATE TABLE b (y)""#), "{said}");
    }
    assert_eq!(node.ask("app/a", &[A, B], "query", COUNT).await, "2");
    node.stop().await;
}

/// The statements before it stay applied, the request does not run, and the next one does
/// not start it again.
#[tokio::test(flavor = "multi_thread")]
async fn a_migration_that_fails_is_not_started_by_every_request() {
    let data = tempfile::tempdir().unwrap();
    let node = Node::start(data.path(), &component(), "").await;
    // It fails for as long as `a` has no row.
    let picky = "CREATE TABLE c AS SELECT abs(CASE count(*) WHEN 0 THEN -9223372036854775808 ELSE 1 END) AS n FROM a";
    let list = [A, B, picky];
    let said = node
        .ask("app/a", &list, "exec", "INSERT INTO b VALUES (1)")
        .await;
    assert!(
        said.contains("409: migration 2 (from 0) failed: "),
        "{said}"
    );
    assert!(
        said.contains("integer overflow"),
        "SQLite's own words: {said}"
    );
    assert_eq!(
        node.ask("app/a", &[A, B], "query", "SELECT count(*) FROM b")
            .await,
        "0"
    );
    // It would succeed now, and is not tried again so soon.
    assert_eq!(
        node.ask("app/a", &[A, B], "exec", "INSERT INTO a VALUES (1)")
            .await,
        "1"
    );
    assert_eq!(node.ask("app/a", &list, "query", COUNT).await, said);
    assert_eq!(node.ask("app/a", &list, "migrate", "").await, said);
    // Another list is: the bad statement corrected.
    assert_eq!(node.ask("app/a", &[A, B, C], "query", COUNT).await, "1");
    let said = node.ask("app/a", &[A, B, C, "COMMIT"], "migrate", "").await;
    assert!(
        said.contains("migration 3 (from 0) failed: a migration may not control"),
        "{said}"
    );
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn its_configuration_says_who_may_use_it() {
    let data = tempfile::tempdir().unwrap();
    let forbidden =
        "database answered 403: only the app's actors and its front may use this database";
    let node = Node::start(
        data.path(),
        &component(),
        "CALLERS=app, other/{name}\nMIGRATORS=app\n",
    )
    .await;
    // `MIGRATORS`: the list is refused, and with it the request.
    let said = node.ask("other/main", &[A], "query", COUNT).await;
    assert!(
        said.contains("403: this caller may use the database, and may not bring migrations"),
        "{said}"
    );
    assert_eq!(node.ask("app/x", &[A], "query", COUNT).await, "0");
    assert_eq!(node.ask("other/main", &[A], "query", COUNT).await, "0");
    assert_eq!(node.ask("other/n", &[A], "query", COUNT).await, forbidden);
    node.stop().await;
    for (config, says) in [
        (
            "MAX_STATEMENTS=none",
            "MAX_STATEMENTS must be a number above 0",
        ),
        (
            "CALLERS=app,,front",
            "CALLERS lists `front`, classes and actors",
        ),
        (
            "MAX_SQL_BYTES=9",
            "too large: statement 0: SQL longer than 9 bytes",
        ),
    ] {
        let node = Node::start(data.path(), &component(), config).await;
        let said = node.ask("app/x", &[], "query", COUNT).await;
        assert!(said.contains(says), "{config}: {said}");
        node.stop().await;
    }
}

/// On the way from a class of one's own: the client has its list already.
#[tokio::test(flavor = "multi_thread")]
async fn a_class_with_its_own_list_takes_a_client_with_the_same() {
    let class = guests::build_guest("../../examples/db/database", "db_database");
    let own = [
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL UNIQUE)",
        "CREATE TABLE vals (k TEXT PRIMARY KEY, v)",
        "CREATE TABLE tags (note INTEGER NOT NULL REFERENCES notes (id) DEFERRABLE INITIALLY DEFERRED, tag TEXT NOT NULL)",
    ];
    let count = "SELECT count(*) FROM notes";
    let data = tempfile::tempdir().unwrap();
    let node = Node::start(data.path(), &class, "").await;
    assert_eq!(node.ask("app/a", &own[..2], "query", count).await, "0");
    assert_eq!(
        node.ask(
            "app/a",
            &own,
            "exec",
            "INSERT INTO notes (body) VALUES ('x')"
        )
        .await,
        "1"
    );
    let more = [&own[..], &["CREATE TABLE more (x)"]].concat();
    let said = node.ask("app/a", &more, "query", count).await;
    assert!(
        said.contains("409: the client has 4 migrations, and this database's class has others"),
        "{said}"
    );
    node.stop().await;
    // Then the component, on what that class wrote.
    let node = Node::start(data.path(), &component(), "").await;
    assert_eq!(node.ask("app/a", &more, "query", count).await, "1");
    assert_eq!(node.ask("app/a", &own, "query", count).await, "1");
    node.stop().await;
}

/// A class of a release from before clients could have a list runs nothing for one that has.
#[tokio::test(flavor = "multi_thread")]
async fn typescript_an_older_class_refuses_a_client_with_a_list() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/guests/ts-released/database-0.19.0.wasm"
    );
    let Some(class) = skips::built(path.as_ref()) else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let node = Node::start(data.path(), &class, "").await;
    let insert = "INSERT INTO a VALUES (1)";
    for what in ["exec", "migrate"] {
        let said = node.ask("app/a", &[A], what, insert).await;
        assert!(
            said.contains("(a database class that is older than this client takes no migrations"),
            "{said}"
        );
    }
    assert_eq!(
        node.ask("app/a", &[], "query", COUNT).await,
        "0",
        "nothing ran"
    );
    assert_eq!(node.ask("app/a", &[], "exec", insert).await, "1");
    node.stop().await;
    // And the component takes its rows over.
    let node = Node::start(data.path(), &component(), "").await;
    assert_eq!(node.ask("app/a", &[A, B], "query", COUNT).await, "1");
    node.stop().await;
}
