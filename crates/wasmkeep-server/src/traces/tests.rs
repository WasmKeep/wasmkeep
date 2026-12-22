#![allow(clippy::unwrap_used)]
use super::*;

fn tracing(ratio: f64, trust: bool) -> (Tracing, Memory) {
    let memory = Memory::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(memory.clone())
        .build();
    let t = Tracing {
        tracer: provider.tracer("test"),
        provider,
        ratio,
        trust,
    };
    (t, memory)
}

/// The sampled decision of a request a node receives (ADR 0044,
/// section 4), by who sent it, the trust flag, the ratio and the flag.
#[test]
fn traces_a_hop_from_a_tracing_node_decides_and_nothing_else_does() {
    // (from a tracing node, trust, ratio, header) -> sampled
    for (node, trust, ratio, header, sampled) in [
        // A hop from a node with tracing on: its flag, whatever the
        // ratio here, with or without the trust flag.
        (true, false, 0.0, Some(YES), true),
        (true, false, 1.0, Some(NO), false),
        (true, true, 0.0, Some(YES), true),
        (true, true, 1.0, Some(NO), false),
        // Anything else (a client, a forward with no proof, a hop from
        // a node that passes on what it got): this node draws.
        (false, false, 0.0, Some(YES), false),
        (false, false, 1.0, Some(NO), true),
        // ...unless the operator trusts what arrives.
        (false, true, 0.0, Some(YES), true),
        (false, true, 1.0, Some(NO), false),
        // No header, or one that does not parse: nothing to follow,
        // from a node or not.
        (true, false, 1.0, None, true),
        (true, false, 0.0, None, false),
        (true, true, 0.0, Some("bad"), false),
        (true, false, 1.0, Some("bad"), true),
    ] {
        let (t, _) = tracing(ratio, trust);
        let mut req = http::Request::builder();
        if let Some(header) = header {
            req = req.header("traceparent", header);
        }
        let mut req = req.body(()).unwrap();
        let span = request_in(Some(&t), &mut req, |_| node);
        let context = span.context.unwrap();
        assert_eq!(
            (context.sampled, span.recording()),
            (sampled, sampled),
            "{node} {trust} {ratio} {header:?}"
        );
        // The trace id is continued either way.
        if header == Some(YES) || header == Some(NO) {
            assert_eq!(context.trace, Trace::parse(YES).unwrap().trace);
        }
    }
    // The sender is asked only when a flag is there to follow and the
    // trust flag does not settle it: no signature is checked for a
    // request with no header.
    let asked = std::cell::Cell::new(0);
    let ask = |_: &mut http::Request<()>| {
        asked.set(asked.get() + 1);
        true
    };
    let (t, _) = tracing(1.0, false);
    let mut none = http::Request::new(());
    let _ = request_in(Some(&t), &mut none, ask);
    let mut bad = http::Request::builder()
        .header("traceparent", "bad")
        .body(())
        .unwrap();
    let _ = request_in(Some(&t), &mut bad, ask);
    let (trusting, _) = tracing(1.0, true);
    let mut yes = http::Request::builder()
        .header("traceparent", YES)
        .body(())
        .unwrap();
    let _ = request_in(Some(&trusting), &mut yes, ask);
    assert_eq!(asked.get(), 0);
    let _ = request_in(Some(&t), &mut yes, ask);
    assert_eq!(asked.get(), 1);
    // Off: not asked, nothing made.
    let off = request_in(None, &mut yes, ask);
    assert!(off.context.is_none() && asked.get() == 1);
}

/// What a hop carries (ADR 0044, section 3): the sending node's `hop`
/// span, in the trace it is sent from, with that trace's decision.
#[test]
fn traces_a_hop_carries_its_own_span_or_nothing() {
    let (t, memory) = tracing(0.0, false);
    let client = "00-feedfacefeedfacefeedfacefeedface-feedfacefeedface-01";
    let request = |header: Option<&str>| {
        let mut req = http::Request::builder();
        if let Some(header) = header {
            req = req.header("traceparent", header);
        }
        req.body(()).unwrap()
    };
    // In a sampled trace: a span, a child of the sender's context, and
    // its id in the header, replacing a client's.
    let parent = test_context(true);
    for sent in [None, Some(client)] {
        let mut req = request(sent);
        let hop = hop_in(Some(&t), Some(parent), "forward", "a", "b", &mut req);
        let context = hop.context.unwrap();
        assert!(hop.recording());
        assert_eq!(context.trace, parent.trace);
        assert_ne!(context.parent, parent.parent);
        assert_eq!(req.headers()["traceparent"], context.header().as_str());
        assert_eq!(req.headers().get_all("traceparent").iter().count(), 1);
        assert!(context.header().ends_with("-01"));
    }
    let spans = std::mem::take(&mut *memory.0.lock().unwrap());
    assert_eq!(spans.len(), 2);
    for span in &spans {
        assert_eq!(span.name, "hop");
        assert_eq!(span.parent_span_id, parent.parent);
        let attribute = |key: &str| {
            span.attributes
                .iter()
                .find(|a| a.key.as_str() == key)
                .map(|a| a.value.as_str().into_owned())
        };
        assert_eq!(attribute("kind").as_deref(), Some("forward"));
        assert_eq!(attribute("node").as_deref(), Some("a"));
        assert_eq!(attribute("peer").as_deref(), Some("b"));
        assert_eq!(attribute("outcome").as_deref(), Some("failed"));
    }
    // In an unsampled trace: the context goes on, flag off, so the
    // receiver makes no span either; no span is made here.
    let mut req = request(Some(client));
    let hop = hop_in(
        Some(&t),
        Some(test_context(false)),
        "call",
        "a",
        "b",
        &mut req,
    );
    assert!(!hop.recording());
    let value = req.headers()["traceparent"].to_str().unwrap().to_owned();
    assert!(value.starts_with("00-1234567890abcdef1234567890abcdef-") && value.ends_with("-00"));
    drop(hop);
    // In no trace (a sweep, a drain): no span, and no header: a node
    // with tracing on never passes on a `traceparent` it did not set.
    let mut req = request(Some(client));
    let hop = hop_in(Some(&t), None, "take", "a", "b", &mut req);
    assert!(hop.context.is_none());
    assert!(req.headers().get("traceparent").is_none());
    drop(hop);
    assert!(memory.0.lock().unwrap().is_empty());
    // Tracing off: the request is not touched, whatever it carries.
    let mut req = request(Some(client));
    let hop = hop_in(None, None, "forward", "a", "b", &mut req);
    assert!(hop.context.is_none());
    assert_eq!(req.headers()["traceparent"], client);
    let mut req = request(None);
    let _ = hop_in(None, Some(parent), "forward", "a", "b", &mut req);
    assert!(req.headers().is_empty());
}

/// The head limits on a hop (ADR 0044, section 3, condition 2): the
/// header is added only if the client's part of the head stays within
/// them, and a client's header that parses is always replaced.
#[test]
fn traces_a_hop_adds_its_header_only_within_the_head_limits() {
    let (t, _) = tracing(1.0, false);
    let parent = Some(test_context(true));
    let full = |traceparent: Option<&str>| {
        let mut req = http::Request::builder();
        let own = usize::from(traceparent.is_some());
        if let Some(value) = traceparent {
            req = req.header("traceparent", value);
        }
        for i in own..crate::http::MAX_REQUEST_HEADERS {
            req = req.header(format!("x-h{i}"), "v");
        }
        // The host's own headers do not count in the client's part.
        req.header("x-wasmkeep-forwarded", "1").body(()).unwrap()
    };
    // At the field count with no header of the client's: unchanged,
    // and the hop says it carried nothing.
    let mut req = full(None);
    let before = req.headers().clone();
    let hop = hop_in(Some(&t), parent, "forward", "a", "b", &mut req);
    assert!(hop.recording());
    assert_eq!(req.headers(), &before);
    // At the field count with the client's own: replaced.
    let mut req = full(Some(NO));
    let hop = hop_in(Some(&t), parent, "forward", "a", "b", &mut req);
    assert_eq!(
        req.headers()["traceparent"],
        hop.context.unwrap().header().as_str()
    );
    assert_eq!(
        crate::http::client_head(&req).1,
        crate::http::MAX_REQUEST_HEADERS
    );
    // At the byte limit exactly, the client's header one that parses
    // (version 00, or a later version's longer form): replaced, and
    // the head no larger than it was.
    let later = format!("{}-more", YES.replacen("00-", "01-", 1));
    for client in [YES, later.as_str()] {
        let mut req = http::Request::builder()
            .header("traceparent", client)
            .body(())
            .unwrap();
        let room = crate::http::MAX_REQUEST_HEAD_BYTES - crate::http::client_head(&req).0;
        req.headers_mut()
            .insert("x-big", "a".repeat(room - 9).parse().unwrap());
        let before = crate::http::client_head(&req).0;
        assert_eq!(before, crate::http::MAX_REQUEST_HEAD_BYTES);
        let hop = hop_in(Some(&t), parent, "forward", "a", "b", &mut req);
        assert_eq!(
            req.headers()["traceparent"],
            hop.context.unwrap().header().as_str()
        );
        assert!(crate::http::client_head(&req).0 <= before);
    }
    // As a forward is when its hop is made: the URI already the
    // peer's address, the client's `Host` still there, and a head
    // that was at the limit when it arrived. The address is not
    // counted twice: the client's header is replaced, never passed on.
    for client in [YES, later.as_str()] {
        let mut req = http::Request::builder()
            .uri("/actor/room/a?q=1")
            .header("host", "app.test")
            .header("traceparent", client)
            .body(())
            .unwrap();
        let room = crate::http::MAX_REQUEST_HEAD_BYTES - crate::http::client_head(&req).0;
        req.headers_mut()
            .insert("x-big", "a".repeat(room - 9).parse().unwrap());
        assert_eq!(
            crate::http::client_head(&req).0,
            crate::http::MAX_REQUEST_HEAD_BYTES
        );
        *req.uri_mut() = "https://node-b.cluster.internal:7443/actor/room/a?q=1"
            .parse()
            .unwrap();
        let hop = hop_in(Some(&t), parent, "forward", "a", "b", &mut req);
        assert_eq!(
            req.headers()["traceparent"],
            hop.context.unwrap().header().as_str()
        );
    }
    // With no header of the client's, the same head has no room: none
    // is added. One byte less in it, and there is room, measured as
    // the owner counts it (the `Host` header, not the address too).
    for (spare, added) in [(69, false), (70, true)] {
        let mut req = http::Request::builder()
            .uri("/actor/room/a?q=1")
            .header("host", "app.test")
            .body(())
            .unwrap();
        let room = crate::http::MAX_REQUEST_HEAD_BYTES - crate::http::client_head(&req).0;
        req.headers_mut()
            .insert("x-big", "a".repeat(room - 9 - spare).parse().unwrap());
        *req.uri_mut() = "https://node-b.cluster.internal:7443/actor/room/a?q=1"
            .parse()
            .unwrap();
        let _ = hop_in(Some(&t), parent, "forward", "a", "b", &mut req);
        assert_eq!(req.headers().contains_key("traceparent"), added, "{spare}");
    }
    // A client's header that does not parse, shorter than the host's,
    // in a head with no room for the host's: removed, not passed on.
    let mut req = http::Request::builder()
        .header("traceparent", "x")
        .body(())
        .unwrap();
    let room = crate::http::MAX_REQUEST_HEAD_BYTES - crate::http::client_head(&req).0;
    req.headers_mut()
        .insert("x-big", "a".repeat(room - 9).parse().unwrap());
    let _ = hop_in(Some(&t), parent, "forward", "a", "b", &mut req);
    assert!(req.headers().get("traceparent").is_none());
    // At the byte limit with none of the client's: unchanged.
    let mut req = http::Request::new(());
    let room = crate::http::MAX_REQUEST_HEAD_BYTES - crate::http::client_head(&req).0;
    req.headers_mut()
        .insert("x-big", "a".repeat(room - 9 - 60).parse().unwrap());
    let _ = hop_in(Some(&t), parent, "forward", "a", "b", &mut req);
    assert!(req.headers().get("traceparent").is_none());
    // One byte of room more than it needs: added.
    let mut req = http::Request::new(());
    let room = crate::http::MAX_REQUEST_HEAD_BYTES - crate::http::client_head(&req).0;
    req.headers_mut().insert(
        "x-big",
        "a".repeat(room - 9 - (11 + 55 + 4)).parse().unwrap(),
    );
    let _ = hop_in(Some(&t), parent, "forward", "a", "b", &mut req);
    assert!(req.headers().get("traceparent").is_some());
    assert_eq!(
        crate::http::client_head(&req).0,
        crate::http::MAX_REQUEST_HEAD_BYTES
    );
}

/// `remote`, `resent` and `status` are set as a default and then as
/// what happened, like `outcome`: one of each on the span.
#[test]
fn traces_a_hop_writes_each_changing_attribute_once() {
    let (t, memory) = tracing(1.0, false);
    let mut req = http::Request::new(());
    let mut hop = hop_in(
        Some(&t),
        Some(test_context(true)),
        "call",
        "a",
        "b",
        &mut req,
    );
    let sent = req.headers()["traceparent"].clone();
    // Sent again on a request built again (a relayed upgrade): the
    // same header by the same rules, replacing a client's.
    let mut again = http::Request::builder()
        .header("traceparent", NO)
        .body(())
        .unwrap();
    hop.resend_in(true, &mut again);
    assert_eq!(again.headers()["traceparent"], sent);
    hop.answered(None);
    hop.answered(Some(http::StatusCode::SERVICE_UNAVAILABLE));
    hop.answered(Some(http::StatusCode::OK));
    drop(hop);
    // A second send with no room for the header: the client's does
    // not go on, and the hop says the header did not go out.
    let mut first = http::Request::new(());
    let mut hop = hop_in(
        Some(&t),
        Some(test_context(true)),
        "upgrade",
        "a",
        "b",
        &mut first,
    );
    let mut full = http::Request::builder().header("traceparent", "x");
    for i in 1..crate::http::MAX_REQUEST_HEADERS {
        full = full.header(format!("x-h{i}"), "v");
    }
    let mut full = full.body(()).unwrap();
    let room = crate::http::MAX_REQUEST_HEAD_BYTES - crate::http::client_head(&full).0;
    full.headers_mut()
        .insert("x-h1", "a".repeat(room).parse().unwrap());
    hop.resend_in(true, &mut full);
    assert!(full.headers().get("traceparent").is_none());
    drop(hop);
    let spans = memory.0.lock().unwrap();
    let values = |key: &str| -> Vec<String> {
        spans[0]
            .attributes
            .iter()
            .filter(|a| a.key.as_str() == key)
            .map(|a| a.value.to_string())
            .collect()
    };
    assert_eq!(values("resent"), ["true"]);
    assert_eq!(values("status"), ["200"]);
    assert_eq!(values("outcome"), ["answered"]);
    assert_eq!(values("carried"), ["true"]);
    let values = |key: &str| -> Vec<String> {
        spans[1]
            .attributes
            .iter()
            .filter(|a| a.key.as_str() == key)
            .map(|a| a.value.to_string())
            .collect()
    };
    assert_eq!(values("resent"), ["true"]);
    assert_eq!(values("carried"), ["false"]);
}
const YES: &str = "00-1234567890abcdef1234567890abcdef-1234567890abcdef-01";
const NO: &str = "00-1234567890abcdef1234567890abcdef-1234567890abcdef-00";

#[test]
fn traceparent_parsing_and_continuation() {
    assert_eq!(Trace::parse(YES).unwrap().header(), YES);
    for malformed in [
        "",
        "00",
        "00-00000000000000000000000000000000-1234567890abcdef-01",
        "00-1234567890abcdef1234567890abcdef-0000000000000000-01",
        "ff-1234567890abcdef1234567890abcdef-1234567890abcdef-01",
        "00-1234567890ABCDEF1234567890abcdef-1234567890abcdef-01",
        "00-1234567890abcdef1234567890abcdef-1234567890abcdef-01-extra",
        "01-short",
        "01-1234567890abcdef1234567890abcdef-1234567890abcdef-01x",
        "00-1234567890abcdef1234567890abcdef-1234567890abcdef-0z",
    ] {
        assert!(Trace::parse(malformed).is_none(), "{malformed}");
    }
    assert!(Trace::parse(&YES.replacen("00-", "01-", 1)).is_some());
    assert!(Trace::parse(&format!("{}-future", YES.replacen("00-", "01-", 1))).is_some());
    assert_eq!(
        edge(Some(YES), 0.0, false).trace,
        Trace::parse(YES).unwrap().trace
    );
    let provider = SdkTracerProvider::builder().build();
    let t = Tracing {
        tracer: provider.tracer("test"),
        provider,
        ratio: 1.0,
        trust: false,
    };
    let parent = edge(Some(YES), 1.0, false);
    let child = Span::new(Some(&t), "request", Some(parent));
    assert_eq!(child.context.unwrap().trace, parent.trace);
    assert_ne!(child.context.unwrap().parent, parent.parent);
}

#[test]
fn traceparent_trust_controls_both_sampled_flags() {
    assert!(!edge(Some(YES), 0.0, false).sampled);
    assert!(edge(Some(NO), 1.0, false).sampled);
    assert!(edge(Some(YES), 0.0, true).sampled);
    assert!(!edge(Some(NO), 1.0, true).sampled);
    assert!(!edge(Some("bad"), 0.0, true).sampled);
    assert!(edge(None, 1.0, true).sampled);
    // Reusing a client-selected ID does not fix the sampling decision.
    let sampled = (0..1000)
        .filter(|_| edge(Some(YES), 0.5, false).sampled)
        .count();
    assert!((300..700).contains(&sampled));
}

#[test]
fn traces_off_preserves_headers_and_unsampled_allocates_no_span() {
    let mut req = http::Request::builder()
        .header("traceparent", "invalid-but-preserved")
        .header("tracestate", "vendor=value")
        .body(())
        .unwrap();
    let off = Span::new(None, "request", None);
    off.inject(&mut req);
    assert!(off.context.is_none() && off.span.is_none());
    assert_eq!(req.headers()["traceparent"], "invalid-but-preserved");
    assert_eq!(req.headers()["tracestate"], "vendor=value");
    let provider = SdkTracerProvider::builder().build();
    let t = Tracing {
        tracer: provider.tracer("test"),
        provider,
        ratio: 0.0,
        trust: false,
    };
    let span = Span::new(Some(&t), "request", Some(edge(Some(YES), 0.0, false)));
    assert!(span.span.is_none());
    span.inject(&mut req);
    assert!(
        req.headers()["traceparent"]
            .to_str()
            .unwrap()
            .ends_with("-00")
    );
    assert_eq!(req.headers()["tracestate"], "vendor=value");
}

#[derive(Debug, Clone, Default)]
struct Memory(std::sync::Arc<std::sync::Mutex<Vec<opentelemetry_sdk::trace::SpanData>>>);
impl opentelemetry_sdk::trace::SpanExporter for Memory {
    async fn export(
        &self,
        spans: Vec<opentelemetry_sdk::trace::SpanData>,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0.lock().unwrap().extend(spans);
        Ok(())
    }
}

/// A witness call inside a sampled trace has a `witness` span with its
/// call, the store's node and the answer; outside one, or in an
/// unsampled one, none.
#[test]
fn a_witness_call_has_a_span_inside_a_sampled_trace_only() {
    let memory = Memory::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(memory.clone())
        .build();
    let t = Tracing {
        tracer: provider.tracer("test"),
        provider,
        ratio: 1.0,
        trust: false,
    };
    let mut span = witness_in(Some(&t), Some(test_context(true)), "append", "b");
    assert!(span.recording());
    span.attribute(OUTCOME, "held");
    drop(span);
    assert!(!witness_in(Some(&t), None, "landed", "b").recording());
    assert!(!witness_in(Some(&t), Some(test_context(false)), "seal", "b").recording());
    let spans = memory.0.lock().unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name, "witness");
    assert_eq!(spans[0].span_kind, opentelemetry::trace::SpanKind::Client);
    let attr = |k: &str| {
        spans[0]
            .attributes
            .iter()
            .filter(|a| a.key.as_str() == k)
            .map(|a| a.value.to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(attr("call"), ["append"]);
    assert_eq!(attr("node"), ["b"]);
    assert_eq!(attr(OUTCOME), ["held"], "the answer replaces the default");
}

#[test]
fn traces_outcome_is_written_once_and_the_last_set_wins() {
    let memory = Memory::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(memory.clone())
        .build();
    let t = Tracing {
        tracer: provider.tracer("test"),
        provider,
        ratio: 1.0,
        trust: false,
    };
    let mut ran = Span::new(Some(&t), "event", None);
    ran.attribute("outcome", "not_run");
    ran.set(KeyValue::new("outcome", "failed"));
    ran.set(KeyValue::new("outcome", "ok"));
    drop(ran);
    let mut refused = Span::new(Some(&t), "event", None);
    refused.attribute("outcome", "not_run");
    drop(refused);
    let outcomes: Vec<Vec<String>> = memory
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|s| {
            s.attributes
                .iter()
                .filter(|a| a.key.as_str() == "outcome")
                .map(|a| a.value.as_str().into_owned())
                .collect()
        })
        .collect();
    assert_eq!(outcomes, [vec!["ok"], vec!["not_run"]]);
}

#[test]
fn traces_method_is_a_known_name_or_other() {
    assert_eq!(method_name(&http::Method::GET), "GET");
    assert_eq!(method_name(&http::Method::PATCH), "PATCH");
    let long = http::Method::from_bytes("X".repeat(4096).as_bytes()).unwrap();
    assert_eq!(method_name(&long), "other");
    assert_eq!(
        method_name(&http::Method::from_bytes(b"get").unwrap()),
        "other"
    );
}

#[test]
fn traces_call_header_is_the_hosts_or_absent() {
    let guest = "00-feedfacefeedfacefeedfacefeedface-feedfacefeedface-01";
    let call = || {
        http::Request::builder()
            .header("traceparent", guest)
            .body(())
            .unwrap()
    };
    // In an event: the event's context, whatever the guest set.
    let context = Trace::parse(NO).unwrap();
    let mut req = call();
    call_header(&mut req, Some(context));
    assert_eq!(req.headers()["traceparent"], NO);
    assert_eq!(req.headers().get_all("traceparent").iter().count(), 1);
    assert_eq!(req.extensions().get::<Trace>(), Some(&context));
    // With no context to give, the guest's does not travel either.
    let mut req = call();
    call_header(&mut req, None);
    assert!(req.headers().get("traceparent").is_none());
}

#[test]
fn traces_guest_header_is_added_only_within_the_head_limits() {
    let context = Trace::parse(YES).unwrap();
    // Room for it: added; a client's value is replaced.
    let mut req = http::Request::builder()
        .header("traceparent", "x")
        .body(())
        .unwrap();
    set_guest_header(&mut req, context);
    assert_eq!(req.headers()["traceparent"], YES);
    // At the field count: the request goes on unchanged...
    let mut full = http::Request::builder();
    for i in 0..crate::http::MAX_REQUEST_HEADERS {
        full = full.header(format!("x-h{i}"), "v");
    }
    let mut req = full.body(()).unwrap();
    set_guest_header(&mut req, context);
    assert!(req.headers().get("traceparent").is_none());
    // ...unless the client's own header is the one replaced.
    let mut full = http::Request::builder().header("traceparent", NO);
    for i in 1..crate::http::MAX_REQUEST_HEADERS {
        full = full.header(format!("x-h{i}"), "v");
    }
    let mut req = full.body(()).unwrap();
    set_guest_header(&mut req, context);
    assert_eq!(req.headers()["traceparent"], YES);
    // At the byte limit, likewise unchanged.
    let mut req = http::Request::builder()
        .header(
            "x-big",
            "a".repeat(crate::http::MAX_REQUEST_HEAD_BYTES - 64),
        )
        .body(())
        .unwrap();
    set_guest_header(&mut req, context);
    assert!(req.headers().get("traceparent").is_none());
}
