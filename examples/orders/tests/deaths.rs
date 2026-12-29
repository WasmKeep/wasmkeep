//! `cargo test`, with the `wasmkeep` command of this version on `PATH` or in `WASMKEEP_BIN`.

use wasmkeep_sdk::test_kit::{After, Before, TestApp, every_death};

const ORDERS: &str = "/actor/orders/main";

fn orders(app: &TestApp) -> String {
    app.get(ORDERS).send().unwrap().text()
}

/// The order is saved, and the node dies before it says so.
#[test]
fn an_order_sent_again_is_kept_once() {
    let app = TestApp::start(".");
    let order = || {
        app.post(ORDERS)
            .header("idempotency-key", "k1")
            .body("tea")
            .send()
    };
    app.node_dies(After::Save("orders/main"));
    assert!(order().is_err(), "nobody hears of it");
    assert_eq!(
        orders(&app),
        "tea\n",
        "on the next node, whose disk was empty"
    );
    assert_eq!(order().unwrap().status(), 200);
    assert_eq!(orders(&app), "tea\n");
    // Before it is saved, nothing is left of it.
    app.node_dies(Before::Save("orders/main"));
    assert!(app.post(ORDERS).body("milk").send().is_err());
    assert_eq!(orders(&app), "tea\n");
    assert_eq!(app.deaths(), 2);
}

/// Wherever the node dies: a client that sends until it has an answer has one order.
#[test]
fn an_order_is_kept_once_wherever_the_node_dies() {
    every_death(".", |app| {
        let order = app.post(ORDERS).header("idempotency-key", "k1").body("tea");
        assert_eq!(order.send_until_answered().status(), 200);
        assert_eq!(orders(app), "tea\n");
    });
}

/// What the key is for: without it, one of the deaths leaves two orders.
#[test]
#[should_panic(expected = "tea\\ntea\\n")]
fn without_a_key_an_order_can_be_there_twice() {
    every_death(".", |app| {
        app.post(ORDERS).body("tea").send_until_answered();
        assert_eq!(orders(app), "tea\n");
    });
}

/// A death that never comes would test nothing: the test fails.
#[test]
#[should_panic(expected = "was to die at a write of orders/other")]
fn a_death_that_does_not_come_fails_the_test() {
    let app = TestApp::start(".");
    app.node_dies(After::Save("orders/other"));
    app.post(ORDERS).body("tea").send_until_answered();
}

#[test]
fn a_key_cannot_confirm_a_different_order() {
    let app = TestApp::start(".");
    let post = |item: &str| {
        app.post(ORDERS)
            .header("idempotency-key", "k1")
            .body(item)
            .send_until_answered()
            .status()
    };
    assert_eq!(post("tea"), 200);
    assert_eq!(post("cake"), 409);
    assert_eq!(post("tea"), 200);
    assert_eq!(orders(&app), "tea\n");
}
