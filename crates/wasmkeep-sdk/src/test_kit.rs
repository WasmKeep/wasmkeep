//! Tests of an app whose node dies: at the moment of a write, which no request from outside
//! can choose. For this machine, in `cargo test`; not for a component.
//!
//! ```toml
//! [dev-dependencies]
//! wasmkeep-sdk = { version = "0.23", features = ["test-kit"] }
//! ```
//!
//! ```no_run
//! use wasmkeep_sdk::test_kit::{After, TestApp, every_death};
//!
//! #[test]
//! fn an_order_sent_again_is_kept_once() {
//!     let app = TestApp::start("wasmkeep.toml");
//!     let order = || app.post("/orders").header("idempotency-key", "k1").body("tea").send();
//!     app.node_dies(After::Save("orders/main")); // at its next durable write, once
//!     assert!(order().is_err()); // no answer: it may have happened
//!     assert_eq!(order().unwrap().status(), 200); // on a new node, with an empty disk
//!     assert_eq!(app.get("/orders").send().unwrap().text(), "tea\n");
//! }
//!
//! #[test]
//! fn an_order_is_kept_once_wherever_the_node_dies() {
//!     every_death("wasmkeep.toml", |app| {
//!         let order = app.post("/orders").header("idempotency-key", "k1").body("tea");
//!         assert_eq!(order.send_until_answered().status(), 200); // as a client does
//!         assert_eq!(app.get("/orders").send_until_answered().text(), "tea\n");
//!     });
//! }
//! ```
//!
//! It builds the project and runs it on a real node, with a bucket in memory, and needs the
//! `wasmkeep` command of this version: on `PATH`, or named by `WASMKEEP_BIN`. The app's
//! language does not matter: the test speaks HTTP to it.
//!
//! **What it does not promise.** One node at a time dies, at a write: not between two of
//! them, and not in every order that a network can bring. A client that tries again within
//! seconds finds the actor here, about 1.3 s after a death; in production that takes 15 s
//! or more. An alarm that is overdue rings within half a second here, and within 10 s
//! there. No clock can be moved.

#![allow(clippy::panic)] // a fault of the kit is the test's, which panics

use std::cell::Cell;
use std::fmt;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::TcpStream;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::json::{self, Json};

/// The form of the lines that `wasmkeep test-kit` speaks.
const FORM: u64 = 1;
const MISFIT: &str =
    "this SDK and the wasmkeep command do not fit each other: use the same version";
const ENDED: &str = "the test kit ended: its log is above";
/// How long a request may take, whatever comes of it, and how long the same is sent again.
const MINUTE: Duration = Duration::from_secs(60);

/// The node dies before the write is in the bucket: nothing is left of it.
#[derive(Debug, Clone, Copy)]
pub enum Before<'a> {
    /// The next durable write of this actor (`orders/main`).
    Save(&'a str),
}

/// The node dies once the write is in the bucket, and before anybody hears of it.
#[derive(Debug, Clone, Copy)]
pub enum After<'a> {
    /// The next durable write of this actor (`orders/main`).
    Save(&'a str),
}

/// [`Before`] or [`After`].
#[derive(Debug, Clone, Copy)]
pub struct Moment<'a> {
    at: &'static str,
    actor: &'a str,
}
impl<'a> From<Before<'a>> for Moment<'a> {
    fn from(Before::Save(actor): Before<'a>) -> Self {
        let at = "before-save";
        Self { at, actor }
    }
}
impl<'a> From<After<'a>> for Moment<'a> {
    fn from(After::Save(actor): After<'a>) -> Self {
        let at = "after-save";
        Self { at, actor }
    }
}

/// A `wasmkeep.toml`, or its directory, and what a test gives it. A path alone is one too.
#[derive(Debug, Clone)]
pub struct Project {
    path: PathBuf,
    values: Vec<(String, String)>,
    serve: Vec<String>,
}

impl Project {
    /// The project at this path.
    #[must_use]
    pub fn at(path: impl AsRef<Path>) -> Self {
        Self {
            path: path.as_ref().to_owned(),
            values: Vec::new(),
            serve: Vec::new(),
        }
    }

    /// A value that the front and every class read with `env::get`: over `.env.local`, which
    /// reaches them as with `wasmkeep dev`. What the project `requires` needs one.
    #[must_use]
    pub fn value(mut self, name: &str, value: &str) -> Self {
        self.values.push((name.to_owned(), value.to_owned()));
        self
    }

    /// Flags of `wasmkeep serve` for the node, such as `["--allow-outbound", "127.0.0.1"]`
    /// for a server of the test's own.
    #[must_use]
    pub fn serve(mut self, flags: &[&str]) -> Self {
        self.serve.extend(flags.iter().map(|&f| f.to_owned()));
        self
    }
}

impl<P: AsRef<Path>> From<P> for Project {
    fn from(path: P) -> Self {
        Self::at(path)
    }
}

struct Kit {
    process: Child,
    input: Option<ChildStdin>,
    said: BufReader<ChildStdout>,
}

impl Kit {
    fn line(&mut self) -> Json {
        let mut line = String::new();
        let read = self.said.read_line(&mut line);
        json::parse(line.trim())
            .filter(|_| read.is_ok())
            .unwrap_or_else(|| panic!("{ENDED}"))
    }

    /// The answer to one request.
    fn ask(&mut self, asked: &str) -> Result<Json, String> {
        let input = self.input.as_mut();
        // One that ended says so in the next line.
        let _ = input.map(|input| writeln!(input, "{asked}").and_then(|()| input.flush()));
        let said = self.line();
        match said.get("error").and_then(Json::as_str) {
            Some(why) => Err(why.to_owned()),
            None => Ok(said.get("ok").cloned().unwrap_or(Json::Null)),
        }
    }
}

/// An app of a `wasmkeep.toml` on a node of its own. It ends when this is dropped.
pub struct TestApp {
    url: String,
    kit: Mutex<Kit>,
}

impl fmt::Debug for TestApp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestApp")
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

impl TestApp {
    /// Builds the project and starts it: `TestApp::start("wasmkeep.toml")`, or a
    /// [`Project`] with values.
    ///
    /// # Panics
    /// The app does not build or start, or there is no `wasmkeep` command: this is for tests.
    #[must_use]
    pub fn start(project: impl Into<Project>) -> Self {
        let named = std::env::var_os("WASMKEEP_BIN").filter(|named| !named.is_empty());
        Self::of(&named.unwrap_or_else(|| "wasmkeep".into()), &project.into())
    }

    fn of(program: &std::ffi::OsStr, project: &Project) -> Self {
        let mut process = Command::new(program)
            .args(["test-kit", "--project"])
            .arg(&project.path)
            .args(
                project
                    .values
                    .iter()
                    .map(|(n, v)| format!("--value={n}={v}")),
            )
            .arg("--")
            .args(&project.serve)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap_or_else(|e| {
                panic!(
                    "the test kit needs the wasmkeep command, on PATH or named by WASMKEEP_BIN \
                     (here {}): {e}",
                    program.display()
                )
            });
        let input = process.stdin.take();
        let Some(said) = process.stdout.take() else {
            panic!("the test kit has no output");
        };
        let mut kit = Kit {
            process,
            input,
            said: BufReader::new(said),
        };
        let first = kit.line();
        let ready = first.get("ready");
        let form = ready.and_then(|r| r.get("form")).and_then(Json::as_count);
        assert!(form == Some(FORM), "{MISFIT}");
        let url = ready.and_then(|r| r.get("url")).and_then(Json::as_str);
        Self {
            url: url.unwrap_or_default().to_owned(),
            kit: Mutex::new(kit),
        }
    }

    /// Where the app answers, `http://127.0.0.1:PORT`: the same through every death. A
    /// request that comes while a node is dead waits for the next one.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Kills the node at this moment, once. The next one starts by itself, with an empty
    /// disk: what it has is what the bucket has. A death that has not come when the app is
    /// dropped fails the test: it would have tested nothing.
    ///
    /// # Panics
    /// The app has no such class, or another death is still to come.
    pub fn node_dies<'a>(&self, moment: impl Into<Moment<'a>>) {
        let Moment { at, actor } = moment.into();
        let mut line = format!("{{\"do\":\"die\",\"at\":\"{at}\",\"actor\":");
        json::write_str(&mut line, actor);
        line.push('}');
        self.told(&line);
    }

    /// Kills the node now, and returns when the next one is there.
    ///
    /// # Panics
    /// The next node did not start.
    pub fn node_dies_now(&self) {
        self.told(r#"{"do":"die","at":"now"}"#);
    }

    /// How many nodes have died. A test that waits for a death may ask whether it came.
    ///
    /// # Panics
    /// The kit ended.
    #[must_use]
    pub fn deaths(&self) -> usize {
        let status = self.told(r#"{"do":"status"}"#);
        let deaths = status.get("deaths").and_then(Json::as_array);
        deaths.map_or(0, <[Json]>::len)
    }

    /// A GET of this path, sent as its [`Request`] says: once, or until it is answered.
    pub fn get(&self, path: &str) -> Request<'_> {
        self.request("GET", path)
    }

    /// A POST to this path.
    pub fn post(&self, path: &str) -> Request<'_> {
        self.request("POST", path)
    }

    /// Any other request.
    pub fn request(&self, method: &str, path: &str) -> Request<'_> {
        Request {
            app: self,
            line: format!("{method} {path}"),
            headers: String::new(),
            body: Vec::new(),
        }
    }

    fn told(&self, line: &str) -> Json {
        let mut kit = self.kit.lock().unwrap_or_else(PoisonError::into_inner);
        let said = kit.ask(line);
        drop(kit);
        said.unwrap_or_else(|why| panic!("{why}"))
    }

    /// `None` once the kit has ended.
    fn status(&self) -> Option<Json> {
        let asked = || {
            let mut kit = self.kit.lock().unwrap_or_else(PoisonError::into_inner);
            kit.ask(r#"{"do":"status"}"#).ok()
        };
        catch_unwind(AssertUnwindSafe(asked)).ok().flatten()
    }
}

thread_local! {
    /// A case of [`every_death`] says itself what a stall means.
    static IN_A_CASE: Cell<bool> = const { Cell::new(false) };
}

/// While one runs, no app says anything of itself as it ends.
struct Quiet;
impl Quiet {
    fn new() -> Self {
        IN_A_CASE.set(true);
        Self
    }
}
impl Drop for Quiet {
    fn drop(&mut self) {
        IN_A_CASE.set(false);
    }
}

impl Drop for TestApp {
    fn drop(&mut self) {
        // A test that would pass: whether it tested what it was to.
        let asked = !IN_A_CASE.get() && !std::thread::panicking();
        let status = asked.then(|| self.status());
        let kit = self.kit.get_mut().unwrap_or_else(PoisonError::into_inner);
        // The end of its input ends the kit, and its node.
        drop(kit.input.take());
        let _ = kit.process.wait();
        let Some(status) = status else { return };
        let Some(status) = status else {
            panic!("{ENDED}")
        };
        if let Some(actor) = status.get("armed").and_then(|a| a.get("actor")?.as_str()) {
            panic!("the node was to die at a write of {actor}, and that actor saved nothing since");
        }
    }
}

/// Runs `test` twice without a death, and then once for each death that can come: before
/// each write that the app saved in the first run, and after it. Each run has the app as
/// it was deployed. Allow some 3 s for each: a test whose app saves ten times takes a
/// minute.
///
/// Write the test as its clients behave: one that has no answer sends the same again. And
/// have it save the same each time: no random number of requests, and no alarm that may
/// come or not.
///
/// # Panics
/// With `test`, after a line that says where the node died; if the app does not save the
/// same in each run, or nothing. If the machine stood still, or was too busy, meanwhile, the
/// run is made again; the third time it says so, and nothing of the app.
pub fn every_death(project: impl Into<Project>, test: impl Fn(&TestApp)) {
    every_death_of(TestApp::start(project), test);
}

fn every_death_of(app: TestApp, test: impl Fn(&TestApp)) {
    // The last case can end without its death.
    let _quiet = Quiet::new();
    let mut said = app.told(r#"{"do":"case"}"#);
    while said.get("case").is_some_and(|case| *case != Json::Null) {
        let ran = catch_unwind(AssertUnwindSafe(|| test(&app)));
        said = app.told(match ran {
            Ok(()) => r#"{"do":"case"}"#,
            Err(_) => r#"{"do":"case","failed":true}"#,
        });
        if let Some(why) = said.get("says").and_then(Json::as_str) {
            panic!("{why}");
        }
        let Err(wrong) = ran else { continue };
        if let Some(place) = said.get("failed").and_then(Json::as_str) {
            eprintln!("test kit: {place}");
            drop(app);
            resume_unwind(wrong);
        }
        // It is made again, or the kit has no word for it.
        assert!(
            said.get("case").is_some_and(|case| *case != Json::Null),
            "{MISFIT}"
        );
    }
    let Some(deaths) = said.get("deaths").and_then(Json::as_count) else {
        panic!("{MISFIT}");
    };
    assert!(
        deaths > 0,
        "the app saved nothing in this test, so no node died"
    );
}

/// A request to the app: [`TestApp::get`], [`TestApp::post`].
#[derive(Debug, Clone)]
#[must_use = "it is sent by `send`"]
pub struct Request<'a> {
    app: &'a TestApp,
    line: String,
    headers: String,
    body: Vec<u8>,
}

impl Request<'_> {
    /// Adds a header.
    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push_str(&format!("{name}: {value}\r\n"));
        self
    }

    /// The body.
    pub fn body(mut self, body: impl Into<Vec<u8>>) -> Self {
        self.body = body.into();
        self
    }

    /// Sends it until an answer comes, as a client does that may send the same again.
    ///
    /// # Panics
    /// None came in a minute.
    pub fn send_until_answered(self) -> Response {
        let started = Instant::now();
        loop {
            match self.clone().send() {
                Ok(answer) => return answer,
                Err(e) => assert!(started.elapsed() < MINUTE, "{e}"),
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Sends it, once.
    ///
    /// # Errors
    /// No whole answer came: the node died, or a minute went by. What was asked for may
    /// have happened.
    pub fn send(self) -> Result<Response, NoAnswer> {
        let host = self.app.url.trim_start_matches("http://");
        let ask = || -> std::io::Result<Vec<u8>> {
            let end = Instant::now() + MINUTE;
            let mut stream = TcpStream::connect(host)?;
            stream.set_write_timeout(Some(MINUTE))?;
            let head = format!(
                "{} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\nContent-Length: {}\r\n{}\r\n",
                self.line,
                self.body.len(),
                self.headers
            );
            stream.write_all(head.as_bytes())?;
            stream.write_all(&self.body)?;
            let mut raw = Vec::new();
            let mut some = [0; 8192];
            loop {
                let left = end.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(std::io::ErrorKind::TimedOut.into());
                }
                stream.set_read_timeout(Some(left))?;
                match stream.read(&mut some)? {
                    0 => return Ok(raw),
                    n => raw.extend_from_slice(some.get(..n).unwrap_or_default()),
                }
            }
        };
        let raw = ask().map_err(|e| NoAnswer(e.to_string()))?;
        Response::read(&raw).ok_or_else(|| NoAnswer("the connection ended before it".into()))
    }
}

/// No answer came, so nobody knows whether it happened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoAnswer(String);
impl fmt::Display for NoAnswer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "no answer ({}): it may have happened", self.0)
    }
}
impl std::error::Error for NoAnswer {}

/// The app's answer.
#[derive(Clone, PartialEq, Eq)]
pub struct Response {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl fmt::Debug for Response {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {:?} {:?}", self.status, self.text(), self.headers)
    }
}

impl Response {
    /// Its status.
    #[must_use]
    pub fn status(&self) -> u16 {
        self.status
    }

    /// The first value of this header, its name in any case.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        let named = |(n, _): &&(String, String)| n.eq_ignore_ascii_case(name);
        self.headers.iter().find(named).map(|(_, v)| v.as_str())
    }

    /// Its body.
    #[must_use]
    pub fn body(&self) -> &[u8] {
        &self.body
    }

    /// Its body as text; what is not UTF-8 as `U+FFFD`.
    #[must_use]
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// `None` unless all of it is there.
    fn read(raw: &[u8]) -> Option<Self> {
        let end = raw.windows(4).position(|w| w == b"\r\n\r\n")?;
        let head = std::str::from_utf8(raw.get(..end)?).ok()?;
        let mut lines = head.split("\r\n");
        let status = lines.next()?.split(' ').nth(1)?.parse().ok()?;
        let headers: Vec<(String, String)> = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.to_owned(), value.trim().to_owned()))
            .collect();
        let rest = raw.get(end + 4..)?;
        let mut answer = Self {
            status,
            headers,
            body: Vec::new(),
        };
        let chunked = answer
            .header("transfer-encoding")
            .is_some_and(|v| v.eq_ignore_ascii_case("chunked"));
        answer.body = if chunked {
            unchunked(rest)?
        } else if let Some(length) = answer.header("content-length") {
            rest.get(..length.parse().ok()?)?.to_vec()
        } else {
            rest.to_vec()
        };
        Some(answer)
    }
}

fn unchunked(mut rest: &[u8]) -> Option<Vec<u8>> {
    let mut body = Vec::new();
    loop {
        let line = rest.windows(2).position(|w| w == b"\r\n")?;
        let size = std::str::from_utf8(rest.get(..line)?).ok()?;
        let size = usize::from_str_radix(size.split(';').next()?.trim(), 16).ok()?;
        if size == 0 {
            return Some(body);
        }
        body.extend_from_slice(rest.get(line + 2..)?.get(..size)?);
        rest = rest.get(line + 2 + size + 2..)?;
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::*;

    #[test]
    fn an_answer_that_was_cut_is_none() {
        let whole = b"HTTP/1.1 201 Created\r\nX-A: 1\r\nContent-Length: 5\r\n\r\nhello";
        let read = Response::read(whole).unwrap();
        assert_eq!((read.status(), read.text().as_str()), (201, "hello"));
        assert_eq!(read.header("x-a"), Some("1"));
        for cut in [0, 10, whole.len() - 6, whole.len() - 1] {
            assert_eq!(Response::read(&whole[..cut]), None, "{cut}");
        }
        let chunks =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nhel\r\n2\r\nlo\r\n0\r\n\r\n";
        assert_eq!(Response::read(chunks).unwrap().text(), "hello");
        assert_eq!(Response::read(&chunks[..chunks.len() - 6]), None);
    }

    /// What every SDK's kit is asked, where a real node cannot be brought to it
    /// (sdks/test-kit-story.txt; the rest is in examples/orders/tests/story.rs).
    #[cfg(unix)]
    mod story {
        use super::*;

        fn sdks() -> PathBuf {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sdks")
        }

        fn fake(project: &str) -> TestApp {
            let program = sdks().join("test-kit-fake.py");
            TestApp::of(program.as_os_str(), &Project::at(project).value("A", "x=y"))
        }

        /// What is said by a test that fails.
        fn fails(test: impl FnOnce()) -> String {
            let wrong = catch_unwind(AssertUnwindSafe(test)).unwrap_err();
            let text = wrong.downcast_ref::<String>().cloned();
            let text = text.or_else(|| wrong.downcast_ref::<&str>().map(|s| (*s).to_owned()));
            format!("fails: {}", text.unwrap())
        }

        fn is(told: &[String], name: &str) {
            let story = std::fs::read_to_string(sdks().join("test-kit-story.txt")).unwrap();
            let part = story.split_once(&format!("\n[{name}]\n")).unwrap().1;
            let part: Vec<&str> = part.lines().take_while(|l| !l.is_empty()).collect();
            assert_eq!(told, part, "{name}");
        }

        #[test]
        fn without_the_command() {
            let app = || drop(TestApp::of("/nowhere/wasmkeep".as_ref(), &Project::at("p")));
            let said = fails(app);
            is(
                &[said.split(" (here").next().unwrap().to_owned()],
                "without the command",
            );
        }

        #[test]
        fn an_answer_that_does_not_come_whole() {
            let app = fake("plain");
            let mut told = Vec::new();
            for path in ["refused", "cut"] {
                let get = app.get(&format!("/{path}"));
                let once = get.clone().send();
                let once = once.map_or("no answer".to_owned(), |r| r.text());
                told.push(format!("{path}, once: {once}"));
                let text = get.send_until_answered().text();
                told.push(format!("{path}, until answered: {}", text.trim_end()));
            }
            let echo = app.post("/echo").body([0, 0xff, 0x41]).send().unwrap();
            let hex: String = echo.body().iter().map(|b| format!("{b:02x}")).collect();
            told.push(format!("echo: {hex}"));
            told.push(format!("deaths: {}", app.deaths()));
            is(&told, "an answer that does not come whole (plain)");
        }

        #[test]
        fn a_test_that_would_pass() {
            let said = fails(|| fake("plain").node_dies(After::Save("orders/main")));
            is(&[said], "a forgotten last step (plain)");
            let said = fails(|| drop(fake("gone")));
            is(&[said], "a kit that cannot be asked (gone)");
            let said = fails(|| every_death_of(fake("no-count"), |_| {}));
            is(&[said], "every death, without a count (no-count)");
            let said = fails(|| every_death_of(fake("plain"), |_| panic!("the test")));
            is(&[said], "every death, no word on a failure (plain)");
        }
    }
}
