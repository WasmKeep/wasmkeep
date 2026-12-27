//! Rooms: the epochs, in the positions that browsers hold.

use super::*;

/// A browser with a room open, as a page has it.
struct Browser {
    process: Child,
    said: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

impl Drop for Browser {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Browser {
    fn open(sdk: &std::path::Path, addr: std::net::SocketAddr) -> Self {
        use std::io::BufRead as _;
        let mut process = Command::new("node")
            .arg(repository(
                "crates/wasmkeep-cli/tests/fixtures/room_browser.mjs",
            ))
            .arg(sdk)
            .arg(addr.to_string())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let lines = std::io::BufReader::new(process.stdout.take().unwrap()).lines();
        let said = std::sync::Arc::<std::sync::Mutex<Vec<String>>>::default();
        let kept = said.clone();
        std::thread::spawn(move || {
            for line in lines.map_while(Result::ok) {
                kept.lock().unwrap().push(line);
            }
        });
        Self { process, said }
    }

    /// Waits until the page shows `what`; everything that it said so far.
    async fn shows(&self, what: &str) -> Vec<String> {
        let begun = Instant::now();
        loop {
            let said = self.said.lock().unwrap().clone();
            if said.iter().any(|line| line == what) {
                return said;
            }
            assert!(begun.elapsed().as_secs() < 90, "no {what:?} in {said:?}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// A page has a room open that is put back. It stays open: it takes away what the room
/// no longer has, and shows everything that is written since. The room is the
/// Rust SDK's, or that of the last TypeScript SDK that has one, which has the other classes
/// but the directory: that is a release's component, the same for every language.
async fn an_open_page_of_a_room_put_back(rust: bool) {
    let (example, sdk) = (
        repository("examples/ts-big-room"),
        repository("sdks/typescript"),
    );
    let class = |class: &str| match class {
        "front" => example.join("front.wasm"),
        _ => repository("crates/wasmkeep-server/tests/guests/ts-released/big-room-0.21.0.wasm"),
    };
    let esbuild = sdk.join("node_modules/esbuild").exists();
    let built = ["room", "pusher", "edge", "relay", "front"].map(class);
    if !built.iter().all(|wasm| skips::is_built(wasm))
        || !skips::language(esbuild, "sdks/typescript/node_modules (npm ci there)")
    {
        return;
    }
    let directory = prebuilt::guest("examples/sharded-kv/directory", "sharded_kv_directory");
    let mut classes = [
        ("room", class("room")),
        ("pusher", class("pusher")),
        ("edge", class("edge")),
        ("relay", class("relay")),
        ("directory", directory),
    ];
    if rust {
        classes[0].1 = prebuilt::guest("crates/wasmkeep-sdk/tests/room-guest", "room_guest");
    }
    let mut app = App::start(&classes, Some(class("front"))).await;
    let write = |app: &App, text: &str| {
        let body = format!(r#"{{"body":"{text}","id":"{text}"}}"#);
        let (status, said) = app.ask("POST", "/rooms/lobby/publish?name=writer", &body);
        assert_eq!(status, 200, "{said}");
    };
    write(&app, "first");
    let page = Browser::open(&sdk, app.addr);
    page.shows("state ready").await;
    for n in 2..=3 {
        write(&app, &format!("kept-{n}"));
    }
    page.shows("message kept-3").await;
    let before = quiet_moment().await;
    // The room starts again after that moment, and so counts another epoch.
    app.restart();
    for n in 4..=5 {
        write(&app, &format!("gone-{n}"));
    }
    page.shows("message gone-5").await;

    app.restore("room/lobby", &before);
    for n in 4..=6 {
        write(&app, &format!("new-{n}"));
    }
    let said = page.shows("message new-6").await;
    let since = said
        .iter()
        .position(|line| line == "message gone-5")
        .unwrap();
    let mut since = said[since + 1..].to_vec();
    since.retain(|line| !line.starts_with("state "));
    assert_eq!(
        since,
        [
            "void 4-5",
            "message new-4",
            "message new-5",
            "message new-6"
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_page_misses_nothing_of_a_typescript_room_put_back() {
    an_open_page_of_a_room_put_back(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_page_misses_nothing_of_a_rust_room_put_back() {
    an_open_page_of_a_room_put_back(true).await;
}
