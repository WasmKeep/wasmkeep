//! What the test kit of every SDK is asked, with one list of what comes of it
//! (sdks/test-kit-story.txt). For the kit, not for an app: yours are as in deaths.rs.

use std::cell::{Cell, RefCell};
use std::panic::{AssertUnwindSafe, catch_unwind};

use wasmkeep_sdk::test_kit::{After, Before, Project, TestApp, every_death};

const ORDERS: &str = "/actor/orders/main";

/// What came, line by line.
#[derive(Default)]
struct Told(RefCell<Vec<String>>);

impl Told {
    fn note(&self, line: impl Into<String>) {
        let line = line.into();
        let mut lines = self.0.borrow_mut();
        if lines.last() != Some(&line) {
            lines.push(line);
        }
    }

    fn orders(&self, app: &TestApp) {
        self.note(format!("orders: {}", orders(app)));
    }

    /// `test` panics with a text, or passes.
    fn outcome(&self, test: impl FnOnce()) -> Option<String> {
        let wrong = catch_unwind(AssertUnwindSafe(test)).err()?;
        let text = wrong.downcast_ref::<String>().cloned();
        let text = text.or_else(|| wrong.downcast_ref::<&str>().map(|s| (*s).to_owned()));
        let text = text.unwrap();
        Some(text.trim_start_matches("every_death: ").to_owned())
    }

    fn is(&self, name: &str) {
        let file = include_str!("../../../sdks/test-kit-story.txt");
        let part = file.split_once(&format!("\n[{name}]\n")).unwrap().1;
        let part: Vec<&str> = part.lines().take_while(|l| !l.is_empty()).collect();
        assert_eq!(*self.0.borrow(), part, "{name}");
    }
}

fn orders(app: &TestApp) -> String {
    let all = app.get(ORDERS).send_until_answered().text();
    all.trim_end().replace('\n', ",")
}

#[test]
fn an_order_sent_again() {
    let told = Told::default();
    let app = TestApp::start(".");
    let tea = || {
        let tea = app.post(ORDERS).header("idempotency-key", "k1");
        tea.body("tea").send()
    };
    app.node_dies(After::Save("orders/main"));
    told.note(tea().map_or("after-save: no answer", |_| "an answer"));
    told.orders(&app);
    told.note(format!("sent again: {}", tea().unwrap().status()));
    told.orders(&app);
    app.node_dies(Before::Save("orders/main"));
    let milk = app.post(ORDERS).body("milk").send();
    told.note(milk.map_or("before-save: no answer", |_| "an answer"));
    told.orders(&app);
    app.node_dies_now();
    told.note(format!("deaths: {}", app.deaths()));
    told.is("an order sent again");
}

#[test]
fn a_death_that_does_not_come() {
    let told = Told::default();
    let given = Project::at(".").value("A", "x=y").serve(&["--no-alarms"]);
    let fails = told.outcome(|| {
        let app = TestApp::start(given);
        let refused = told.outcome(|| app.node_dies(After::Save("x/y"))).unwrap();
        let refused = refused.split(" in ").next().unwrap();
        told.note(format!("refused: {refused}"));
        app.node_dies(After::Save("orders/other"));
        let sent = app.post(ORDERS).body("tea").send_until_answered();
        told.note(format!("sent: {}", sent.status()));
    });
    told.note(format!("fails: {}", fails.unwrap()));
    told.is("a death that does not come");
}

#[test]
fn every_death_with_a_key_and_without() {
    for (key, name) in [(true, "with"), (false, "without")] {
        let told = Told::default();
        let died = Cell::new(0);
        let fails = told.outcome(|| {
            every_death(".", |app| {
                let order = app.post(ORDERS).body("tea");
                let order = if key {
                    order.header("idempotency-key", "k1")
                } else {
                    order
                };
                order.send_until_answered();
                let (all, before) = (orders(app), died.replace(app.deaths()));
                let death = if app.deaths() > before { "a" } else { "no" };
                told.note(format!("{death} death: {all}"));
                assert_eq!(all, "tea");
            });
        });
        told.note(if fails.is_some() { "fails" } else { "passes" });
        told.is(&format!("every death, {name} a key"));
    }
}

#[test]
fn every_death_of_a_test_that_proves_nothing() {
    let told = Told::default();
    let fails = told.outcome(|| every_death(".", |_| {}));
    told.note(format!("fails: {}", fails.unwrap()));
    told.is("every death, nothing saved");

    let (told, runs) = (Told::default(), Cell::new(0));
    let fails = told.outcome(|| {
        every_death(".", |app| {
            runs.set(runs.get() + 1);
            for _ in 0..runs.get() {
                app.post(ORDERS).body("tea").send_until_answered();
            }
        });
    });
    told.note(format!("fails: {}", fails.unwrap()));
    told.is("every death, otherwise each time");
}
