//! The node dies at every write (docs/build/testing.md). `cargo test`, with the `wasmkeep`
//! command of this version on `PATH` or in `WASMKEEP_BIN`.

use wasmkeep_sdk::test_kit::{Project, Request, TestApp, every_death};

const TOKEN: &str = "0123456789abcdef0123456789abcdef";

fn todo() -> Project {
    Project::at("..").value("TOKENS", &format!("alice:{TOKEN}"))
}

fn signed_in(request: Request<'_>) -> Request<'_> {
    request.header("authorization", &format!("Bearer {TOKEN}"))
}

fn list(app: &TestApp) -> String {
    signed_in(app.get("/api/todos"))
        .send_until_answered()
        .text()
}

/// An item that alice was told is there, is.
#[test]
fn what_was_answered_is_kept_wherever_the_node_dies() {
    every_death(todo(), |app| {
        let add = signed_in(app.post("/api/todos")).body("milk");
        assert_eq!(add.send_until_answered().status(), 201);
        let kept = list(app);
        assert!(kept.contains("milk"), "{kept}");
        // It has no key of its own, so one that is sent again can be there twice: she sees
        // it, and deletes one.
        let id = kept.split(&[':', ','][..]).nth(1).unwrap().to_owned();
        let delete = signed_in(app.request("DELETE", &format!("/api/todos/{id}")));
        let status = delete.send_until_answered().status();
        assert!(status == 204 || status == 404, "{status}");
        assert!(!list(app).contains(&format!("\"id\":{id},")));
    });
}
