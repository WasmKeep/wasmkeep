//! Queues: the numbers of messages.

use super::*;

/// The jobs example: its queue `inbox`.
pub(super) struct Jobs(pub(super) App);

impl Jobs {
    pub(super) async fn start() -> Self {
        Self(App::start(&Self::classes(), None).await)
    }

    pub(super) fn classes() -> [(&'static str, PathBuf); 3] {
        let class = |class: &'static str| {
            let wasm = prebuilt::guest(&format!("examples/jobs/{class}"), &format!("jobs_{class}"));
            (class, wasm)
        };
        ["app", "kv", "queue"].map(class)
    }

    pub(super) fn ask(&self, method: &str, path: &str, body: &str) -> (u16, String) {
        self.0.ask(method, &format!("/actor/app/main/{path}"), body)
    }

    /// Sends one message, and says its number.
    pub(super) fn push(&self, body: &str) -> u64 {
        let (status, id) = self.ask("POST", "inbox", body);
        assert_eq!(status, 200, "{id}");
        id.parse().unwrap()
    }

    /// Leases everything, for an hour: `(number, attempt, body)`.
    pub(super) fn lease(&self) -> Vec<(u64, u32, String)> {
        let path = "inbox/lease?max=100&visibility_ms=3600000";
        let (status, lines) = self.ask("POST", path, "");
        assert_eq!(status, 200, "{lines}");
        let one = |line: &str| {
            let mut parts = line.splitn(3, ' ');
            let mut next = || parts.next().unwrap();
            let (id, attempt) = (next().parse().unwrap(), next().parse().unwrap());
            (id, attempt, next().to_owned())
        };
        lines.lines().map(one).collect()
    }
}

/// A worker holds messages of a queue that is put back to before they were sent. What it
/// says of them afterwards is of no message that was sent since.
#[tokio::test(flavor = "multi_thread")]
async fn a_queue_gives_no_number_again_after_a_restore() {
    let jobs = Jobs::start().await;
    for n in 1..=3 {
        jobs.push(&format!("kept-{n}"));
    }
    let before = quiet_moment().await;
    let gone = [jobs.push("gone-4"), jobs.push("gone-5")];
    let held = jobs.lease();
    assert_eq!(held.len(), 5, "{held:?}");

    jobs.0.restore("queue/inbox", &before);
    let new = [jobs.push("new-1"), jobs.push("new-2")];
    // A consumer that keeps the numbers of what it did, to drop what comes twice, takes
    // neither for one that it had.
    assert!(
        new.iter().all(|id| held.iter().all(|m| m.0 != *id)),
        "{new:?}"
    );
    // Another worker has everything there is now, also under a first attempt.
    let mut left: Vec<String> = jobs.lease().into_iter().map(|m| m.2).collect();
    left.sort();
    assert_eq!(left, ["kept-1", "kept-2", "kept-3", "new-1", "new-2"]);
    // The first one says that it is done with those that were taken back.
    for (id, attempt, body) in held.iter().filter(|m| gone.contains(&m.0)) {
        let path = format!("inbox/ack?id={id}&attempt={attempt}");
        let (status, _) = jobs.ask("POST", &path, "");
        assert_eq!(
            status, 409,
            "{body} was message {id}: its ack took {new:?} away"
        );
    }
    let (_, stats) = jobs.ask("GET", "inbox/stats", "");
    assert_eq!(stats, "ready=0 delayed=0 in_flight=5 dead=0");
}
