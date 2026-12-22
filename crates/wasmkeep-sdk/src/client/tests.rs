//! Ported case by case from sdks/typescript/test/typed-client.test.ts,
//! and the shared problem vectors (sdks/typescript/test/fixtures/
//! problem-vectors.json) driven through the client's failure mapping.
use super::*;
use std::cell::{Cell, RefCell};

crate::record! {
    #[derive(Debug, Clone, PartialEq)]
    struct AddItem { sku: String, qty: i64 }
}
crate::record! {
    #[derive(Debug, Clone, PartialEq)]
    struct Count { count: i64, note: Option<Nullable<String>> }
}
crate::record! {
    #[derive(Debug, Clone, PartialEq)]
    struct OutOfStock { left: i64 }
}

crate::contract! {
    mod cart {
        fn add_item(AddItem) -> Count
            = POST |i: &AddItem| crate::url_path!("/items/{}", i.sku),
            errors AddItemError {
                OutOfStock("cart.out_of_stock"): OutOfStock,
                Closed("cart.closed"),
            };
        fn ping() -> () = GET "/ping";
        fn small() -> Value = GET "/";
    }
}

type Handler = Box<dyn Fn(&str, &WireRequest) -> Result<WireAnswer, CallError>>;

struct Fake {
    handle: Handler,
    calls: RefCell<Vec<(String, WireRequest)>>,
    many: Cell<usize>,
}

impl Transport for &Fake {
    fn call(&self, address: &str, request: &WireRequest) -> Result<WireAnswer, CallError> {
        self.calls
            .borrow_mut()
            .push((address.to_owned(), request.clone()));
        (self.handle)(address, request)
    }
    fn call_many(&self, calls: &[(String, WireRequest)]) -> Vec<Result<WireAnswer, CallError>> {
        self.many.set(self.many.get() + 1);
        calls.iter().map(|(a, r)| (self.handle)(a, r)).collect()
    }
}

fn fake(f: impl Fn(&str, &WireRequest) -> Result<WireAnswer, CallError> + 'static) -> Fake {
    Fake {
        handle: Box::new(f),
        calls: RefCell::new(Vec::new()),
        many: Cell::new(0),
    }
}

fn answer(status: u16, ct: &str, body: &str) -> Result<WireAnswer, CallError> {
    Ok(WireAnswer {
        status,
        headers: vec![("content-type".into(), ct.into())],
        body: body.as_bytes().to_vec(),
    })
}
fn json_answer(status: u16, body: &str) -> Result<WireAnswer, CallError> {
    answer(status, "application/json", body)
}
fn raw(status: u16, body: &[u8]) -> Result<WireAnswer, CallError> {
    Ok(WireAnswer {
        status,
        headers: vec![],
        body: body.to_vec(),
    })
}
fn problem_answer(status: u16, code: &str, details: Option<&str>) -> Result<WireAnswer, CallError> {
    let mut p = Problem::new(code, "m").unwrap();
    if let Some(d) = details {
        p = p.with_details(d).unwrap();
    }
    let r = problem::response(status, &p).unwrap();
    Ok(WireAnswer {
        status: r.status,
        headers: r.headers,
        body: r.body,
    })
}
fn item(sku: &str, qty: i64) -> AddItem {
    AddItem {
        sku: sku.into(),
        qty,
    }
}

#[test]
fn a_success_is_decoded_and_the_request_carries_the_encoded_path_and_body() {
    let t = fake(|_, _| json_answer(200, r#"{"count":3,"extra":1}"#));
    let c = cart::Client::with_transport(&t, "cart/alice");
    let r = c.add_item(&item("a/b", 2)).unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(
        r.value,
        Count {
            count: 3,
            note: None
        }
    );
    let calls = t.calls.borrow();
    assert_eq!(calls[0].0, "cart/alice");
    assert_eq!(calls[0].1.method, "POST");
    assert_eq!(calls[0].1.path, "/items/a%2Fb");
    assert_eq!(
        calls[0].1.body.as_deref(),
        Some(&br#"{"sku":"a/b","qty":2}"#[..])
    );
    assert!(
        calls[0]
            .1
            .headers
            .contains(&("content-type".into(), "application/json".into()))
    );
    assert!(
        calls[0]
            .1
            .headers
            .contains(&("accept".into(), "application/json".into()))
    );
}

#[test]
fn http_200_with_the_wrong_shape_is_invalid_response_not_a_value() {
    for body in [
        r#"{"count":"3"}"#,
        r#"{"count":1.5}"#,
        "[]",
        "null",
        r#"{"note":null}"#,
        "not json",
        "",
    ] {
        let t = fake(move |_, _| json_answer(200, body));
        let r = cart::Client::with_transport(&t, "a/b").add_item(&item("s", 1));
        assert!(
            matches!(r, Err(Failure::InvalidResponse { .. })),
            "{body}: {r:?}"
        );
    }
    let t = fake(|_, _| raw(200, &[0xff]));
    let r = cart::Client::with_transport(&t, "a/b").add_item(&item("s", 1));
    assert!(matches!(r, Err(Failure::InvalidResponse { .. })));
    // null in an optional-and-nullable key is a value; null in a plain key is not.
    let t = fake(|_, _| json_answer(200, r#"{"count":1,"note":null}"#));
    let r = cart::Client::with_transport(&t, "a/b")
        .add_item(&item("s", 1))
        .unwrap();
    assert_eq!(r.value.note, Some(Nullable(None)));
}

#[test]
fn an_empty_success_is_no_value_and_an_oversized_one_is_refused() {
    let t = fake(|_, _| raw(204, b""));
    let r = cart::Client::with_transport(&t, "a/b").ping().unwrap();
    assert_eq!((r.status, r.value), (204, ()));
    let t = fake(|_, _| json_answer(200, r#""123456789""#));
    let c = Client::new(&t);
    let op = cart::small().max_response_bytes(8);
    assert!(matches!(
        c.call("a/b", &op, &()),
        Err(Failure::InvalidResponse { .. })
    ));
    assert!(c.call("a/b", &cart::small(), &()).is_ok());
}

#[test]
fn input_that_is_not_valid_sends_nothing() {
    let t = fake(|_, _| json_answer(200, "{}"));
    // 2^53 is not a safe integer.
    let r = cart::Client::with_transport(&t, "a/b").add_item(&item("s", 1 << 53));
    assert!(matches!(r, Err(Failure::InvalidRequest { .. })));
    // A path value of `..` is refused.
    let r = cart::Client::with_transport(&t, "a/b").add_item(&item("..", 1));
    assert!(matches!(r, Err(Failure::InvalidRequest { .. })));
    assert!(t.calls.borrow().is_empty());
}

#[test]
fn declared_errors_come_back_typed_and_undeclared_and_odd_ones_stay_explicit() {
    let run = |a: Result<WireAnswer, CallError>| {
        let t = fake(move |_, _| a.clone());
        cart::Client::with_transport(&t, "a/b").add_item(&item("s", 1))
    };
    match run(problem_answer(
        409,
        "cart.out_of_stock",
        Some(r#"{"left":2}"#),
    )) {
        Err(Failure::Declared {
            status: 409, error, ..
        }) => {
            assert_eq!(error.code(), "cart.out_of_stock");
            assert_eq!(
                error,
                cart::AddItemError::OutOfStock(OutOfStock { left: 2 })
            );
        }
        other => panic!("{other:?}"),
    }
    assert!(matches!(
        run(problem_answer(409, "cart.closed", None)),
        Err(Failure::Declared {
            error: cart::AddItemError::Closed(()),
            ..
        })
    ));
    assert!(matches!(
        run(problem_answer(409, "cart.new_thing", Some(r#"{"a":1}"#))),
        Err(Failure::Problem { .. })
    ));
    assert!(matches!(
        run(problem_answer(
            409,
            "cart.out_of_stock",
            Some(r#"{"left":"many"}"#)
        )),
        Err(Failure::InvalidDetails { .. })
    ));
    assert!(matches!(
        run(problem_answer(
            409,
            "cart.closed",
            Some(r#"{"surprise":1}"#)
        )),
        Err(Failure::InvalidDetails { .. })
    ));
    let ct = problem::CONTENT_TYPE;
    assert!(matches!(
        run(answer(400, ct, r#"{"v":7,"code":"x","message":"m"}"#)),
        Err(Failure::UnsupportedEnvelope { version: 7, .. })
    ));
    assert!(matches!(
        run(answer(400, ct, "garbage")),
        Err(Failure::MalformedEnvelope { .. })
    ));
    // A prototype-named code is just an undeclared code.
    assert!(matches!(
        run(problem_answer(400, "constructor", None)),
        Err(Failure::Problem { .. })
    ));
}

#[test]
fn legacy_answers_plain_text_and_bare_json_failures_are_http_failures() {
    let t = fake(|_, _| answer(500, "text/plain", "internal error\n"));
    match cart::Client::with_transport(&t, "a/b").ping() {
        Err(Failure::Http { status: 500, text }) => {
            assert_eq!(text.as_deref(), Some("internal error\n"))
        }
        other => panic!("{other:?}"),
    }
    let t = fake(|_, _| json_answer(404, r#"{"error":"nope"}"#));
    assert!(matches!(
        cart::Client::with_transport(&t, "a/b").ping(),
        Err(Failure::Http { status: 404, .. })
    ));
    let t = fake(|_, _| raw(302, b""));
    assert!(matches!(
        cart::Client::with_transport(&t, "a/b").ping(),
        Err(Failure::Http { .. })
    ));
}

#[test]
fn transport_failures_are_their_own_kind_whatever_the_status_would_suggest() {
    for kind in [
        "timeout",
        "failed",
        "reentrant",
        "too-large",
        "invalid-address",
        "future-kind",
    ] {
        let t = fake(move |_, _| Err(CallError::new(kind, kind)));
        match cart::Client::with_transport(&t, "a/b").ping() {
            Err(Failure::Transport(e)) => {
                assert_eq!(e.kind, kind);
                assert_eq!(e.known().is_some(), kind != "future-kind");
            }
            other => panic!("{other:?}"),
        }
    }
    // A 503 answer is the callee's answer, not a transport failure.
    let t = fake(|_, _| raw(503, b"busy"));
    assert!(matches!(
        cart::Client::with_transport(&t, "a/b").ping(),
        Err(Failure::Http { status: 503, .. })
    ));
}

#[test]
fn the_bound_client_calls_its_actor() {
    let t = fake(|_, _| json_answer(200, r#"{"count":1}"#));
    let c = cart::Client::with_transport(&t, "cart/alice");
    assert!(c.add_item(&item("s", 1)).is_ok());
    assert_eq!(t.calls.borrow()[0].0, "cart/alice");
    assert_eq!(c.address(), "cart/alice");
}

#[test]
fn batch_keeps_input_order_and_each_entry_fails_or_succeeds_on_its_own() {
    let seen = std::rc::Rc::new(RefCell::new(Vec::<String>::new()));
    let s2 = seen.clone();
    let t = fake(move |address, r| {
        s2.borrow_mut().push(format!("{address}{}", r.path));
        match address {
            "gone/x" => Err(CallError::new("invalid-address", "no such class")),
            "late/x" => Err(CallError::new("timeout", "timeout")),
            "full/x" => problem_answer(409, "cart.out_of_stock", Some(r#"{"left":0}"#)),
            _ => json_answer(200, &format!(r#"{{"count":{}}}"#, s2.borrow().len())),
        }
    });
    let c = Client::new(&t);
    let mut b = c.batch();
    let h0 = b.add("a/1", &cart::add_item(), &item("s", 1));
    let h1 = b.add("gone/x", &cart::ping(), &());
    let h2 = b.add("full/x", &cart::add_item(), &item("s", 1));
    let h3 = b.add("a/2", &cart::add_item(), &item("bad", 1 << 60));
    let h4 = b.add("late/x", &cart::ping(), &());
    let h5 = b.add("a/3", &cart::add_item(), &item("s", 1));
    let mut r = b.send();
    assert_eq!(r.len(), 6);
    assert!(r.take(h0).is_ok());
    assert!(matches!(r.take(h1), Err(Failure::Transport(e)) if e.kind == "invalid-address"));
    assert!(matches!(r.take(h2), Err(Failure::Declared { .. })));
    assert!(matches!(r.take(h3), Err(Failure::InvalidRequest { .. })));
    assert!(matches!(r.take(h4), Err(Failure::Transport(e)) if e.kind == "timeout"));
    assert!(r.take(h5).is_ok());
    // Taken once only.
    assert!(matches!(r.take(h5), Err(Failure::InvalidRequest { .. })));
    // The invalid entry was never sent.
    assert_eq!(
        *seen.borrow(),
        [
            "a/1/items/s",
            "gone/x/ping",
            "full/x/items/s",
            "late/x/ping",
            "a/3/items/s"
        ]
    );
}

#[test]
fn batch_the_limit_is_the_hosts_and_an_empty_batch_calls_nothing() {
    let t = fake(|_, _| json_answer(200, "null"));
    let c = Client::new(&t);
    assert!(c.batch().send().is_empty());
    assert_eq!(t.many.get(), 0);
    let mut b = c.batch();
    let hs: Vec<_> = (0..MAX_BATCH)
        .map(|_| b.add("a/b", &cart::small(), &()))
        .collect();
    let mut r = b.send();
    assert_eq!(t.many.get(), 1);
    assert!(hs.into_iter().all(|h| r.take(h).is_ok()));
    let mut b = c.batch();
    let hs: Vec<_> = (0..=MAX_BATCH)
        .map(|_| b.add("a/b", &cart::small(), &()))
        .collect();
    let mut r = b.send();
    assert_eq!(r.len(), MAX_BATCH + 1);
    assert!(
        hs.into_iter()
            .all(|h| matches!(r.take(h), Err(Failure::Transport(e)) if e.kind == "failed"))
    );
    assert_eq!(t.many.get(), 1);
    assert_eq!(MAX_BATCH, 16);
}

#[test]
fn a_hostile_envelope_in_one_batch_entry_does_not_cost_the_others_their_results() {
    let hostile = format!(
        r#"{{"v":1,"code":"x","message":"m","extra":{}0{}}}"#,
        "[".repeat(8000),
        "]".repeat(8000)
    );
    let t = fake(move |address, _| {
        if address == "evil/x" {
            answer(400, problem::CONTENT_TYPE, &hostile)
        } else {
            json_answer(200, r#"{"count":1}"#)
        }
    });
    let c = Client::new(&t);
    let mut b = c.batch();
    let a = b.add("a/1", &cart::add_item(), &item("s", 1));
    let e = b.add("evil/x", &cart::add_item(), &item("s", 1));
    let z = b.add("a/2", &cart::add_item(), &item("s", 1));
    let mut r = b.send();
    assert!(r.take(a).is_ok() && r.take(z).is_ok());
    assert!(matches!(r.take(e), Err(Failure::MalformedEnvelope { .. })));
}

#[test]
fn the_shared_problem_vectors_map_to_the_same_failure_kinds() {
    // Copied by reference from the TypeScript SDK's fixture, as problem.rs does.
    const VECTORS: &str =
        include_str!("../../../../sdks/typescript/test/fixtures/problem-vectors.json");
    let all = json::parse(VECTORS).expect("vectors are JSON");
    let decode = all.get("decode").and_then(Value::as_array).unwrap();
    assert!(!decode.is_empty());
    for v in decode {
        let s = |k: &str| v.get(k).and_then(Value::as_str).unwrap().to_owned();
        let status = match v.get("status") {
            Some(Value::Number(n)) => *n as u16,
            _ => panic!("status"),
        };
        let name = s("name");
        let (ct, body) = (s("content_type"), s("body"));
        let want = v
            .get("expect")
            .and_then(|e| e.get("kind"))
            .and_then(Value::as_str)
            .unwrap();
        let t = fake(move |_, _| {
            Ok(WireAnswer {
                status,
                headers: vec![("content-type".into(), ct.clone())],
                body: body.clone().into_bytes(),
            })
        });
        let got = cart::Client::with_transport(&t, "a/b").ping();
        let kind = match &got {
            Err(f) => f.kind(),
            Ok(_) => "success",
        };
        let expected = match want {
            "problem" => "problem",
            "malformed" => "malformed-envelope",
            "unsupported-version" => "unsupported-envelope",
            // A 200 with the envelope type is a success status: its body is not `()`.
            "plain" if status < 300 => "invalid-response",
            "plain" => "http",
            other => panic!("{other}"),
        };
        assert_eq!(kind, expected, "{name}");
        if let (Err(Failure::Problem { problem, .. }), Some(code)) = (
            &got,
            v.get("expect")
                .and_then(|e| e.get("code"))
                .and_then(Value::as_str),
        ) {
            assert_eq!(problem.code(), code, "{name}");
        }
    }
}

#[test]
fn paths_are_encoded_as_one_segment_and_dot_segments_are_refused() {
    assert_eq!(
        url_path("/a/{}/b/{}", &[&"x y", &5]).unwrap(),
        "/a/x%20y/b/5"
    );
    assert_eq!(url_path("/{}", &[&"a/b?c#d"]).unwrap(), "/a%2Fb%3Fc%23d");
    assert_eq!(
        url_path("/{}", &[&"it's (!)*"]).unwrap(),
        "/it%27s%20%28%21%29%2A"
    );
    assert_eq!(url_path("/{}", &[&"é"]).unwrap(), "/%C3%A9");
    assert!(url_path("/{}", &[&"."]).is_err());
    assert!(url_path("/{}", &[&".."]).is_err());
    assert!(url_path("/{}/{}", &[&"a"]).is_err());
    assert_eq!(
        with_query("/", &[("limit", &5), ("tag", &"a b"), ("tag", &"c")]).unwrap(),
        "/?limit=5&tag=a%20b&tag=c"
    );
    assert_eq!(
        with_query("/x?a=1", &[("b", &true)]).unwrap(),
        "/x?a=1&b=true"
    );
    for bad in [
        "x",
        "/a b",
        "/a#b",
        "/a\\b",
        "/a/../b",
        "/a/%2e%2E/b",
        "/./",
        "/a\u{7f}",
    ] {
        assert!(check_path(bad).is_err(), "{bad}");
    }
    assert!(check_path("/a/b..c/%2e%2ex?q=/../").is_ok());
}
