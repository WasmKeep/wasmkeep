//! The whole app put back from a backup that was taken before its classes stored whose
//! their counters are. Nothing in such a database says that it was put back: the host
//! says it.

use super::queues::Jobs;
use super::*;

fn backup(app: &App, args: &[&str]) {
    let mut command = command(&app.live);
    command.args(["backup"]).args(args);
    done(
        &command
            .args(["--app", "acme/shop"])
            .args(BUCKET)
            .output()
            .unwrap(),
    );
}

/// Three messages are in the backup. A worker holds two that came after it; the app is
/// put back, and its queue is of this SDK from then on. What the worker says of them is of
/// no message that was sent since.
#[tokio::test(flavor = "multi_thread")]
async fn a_queue_of_an_old_backup_gives_no_number_again() {
    let mut old = Jobs::classes();
    old[2].1 = prebuilt::guest(
        "crates/wasmkeep-sdk/tests/queue-guest-v0192",
        "queue_guest_v0192",
    );
    let mut jobs = Jobs(App::start(&old, None).await);
    for n in 1..=3 {
        jobs.push(&format!("kept-{n}"));
    }
    quiet_moment().await;
    backup(&jobs.0, &["create", "--to", "s3://live/archive"]);
    let gone = [jobs.push("gone-4"), jobs.push("gone-5")];
    assert_eq!(gone, [4, 5]);
    let held = jobs.lease();
    jobs.0.stop();

    backup(
        &jobs.0,
        &[
            "restore",
            "--from",
            "s3://live/archive",
            "--in-place",
            "--deploy",
            "keep",
        ],
    );
    App::deploy(&jobs.0.live, &Jobs::classes(), None);
    jobs.0.restart();
    let new = [jobs.push("new-1"), jobs.push("new-2")];
    let left = jobs.lease().len();
    for (id, attempt, body) in held.iter().filter(|m| gone.contains(&m.0)) {
        let path = format!("inbox/ack?id={id}&attempt={attempt}");
        let (status, _) = jobs.ask("POST", &path, "");
        assert_eq!(
            status, 409,
            "{body} was message {id}: its ack took {new:?} away"
        );
    }
    let (_, stats) = jobs.ask("GET", "inbox/stats", "");
    assert_eq!((left, &*stats), (5, "ready=0 delayed=0 in_flight=5 dead=0"));
}
