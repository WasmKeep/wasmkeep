use super::*;

fn actor(name: &str) -> ActorAddress {
    ActorAddress::new("t", "c", name).unwrap()
}

#[test]
fn configured_actor_zero_and_app_and_process_limits() {
    let shared = crate::SocketBudget::new(2, 2);
    let first = Sockets::new(
        crate::SocketLimits {
            per_actor: 0,
            per_app: 1,
            queued_bytes_per_app: None,
            queued_bytes_per_client: None,
        },
        Arc::clone(&shared),
    );
    let second = Sockets::new(
        crate::SocketLimits {
            per_actor: 1,
            per_app: 2,
            queued_bytes_per_app: None,
            queued_bytes_per_client: None,
        },
        Arc::clone(&shared),
    );
    assert!(matches!(first.open(actor("a")), Err(OpenError::ActorFull)));
    let a = first.reserve().unwrap();
    assert!(first.reserve().is_none(), "app cap below process cap");
    assert_eq!(
        shared.in_use(),
        1,
        "failed app reservation returns process permit"
    );
    let b = second.reserve().unwrap();
    assert!(second.reserve().is_none(), "shared process cap");
    drop(a);
    assert!(second.reserve().is_some());
    drop(b);
    assert_eq!(shared.in_use(), 0);
    let opened = second.open(actor("a")).unwrap();
    assert!(matches!(second.open(actor("a")), Err(OpenError::ActorFull)));
    second.begin_close(opened.id);
    assert!(second.open(actor("a")).is_err());
    second.remove(opened.id);
    assert!(second.open(actor("a")).is_ok());
}

#[test]
fn each_socket_keeps_who_opened_it_until_removed() {
    let sockets = Sockets::default();
    let a = actor("a");
    let outside = sockets.open(a.clone()).unwrap();
    let front = sockets.open_as(a.clone(), Opener::Front).unwrap();
    sockets.accept(front.id);
    assert_eq!(sockets.opener(outside.id), Opener::Outside);
    assert_eq!(sockets.opener(front.id), Opener::Front);
    // Still the front's while its close is delivered.
    sockets.begin_close(front.id);
    assert_eq!(sockets.opener(front.id), Opener::Front);
    sockets.remove(front.id);
    assert_eq!(sockets.opener(front.id), Opener::Outside);
    assert_eq!(sockets.opener(12_345), Opener::Outside);
}

#[test]
fn pending_sockets_are_invisible_until_accepted() {
    let sockets = Sockets::default();
    let a = actor("a");
    let first = sockets.open(a.clone()).unwrap();
    sockets.accept(first.id);
    let pending = sockets.open(a.clone()).unwrap();
    assert_eq!(sockets.of(&a, None), vec![first.id]);
    assert!(matches!(
        sockets.send(&a, pending.id, WsMessage::text("x"), None),
        Err(SendError::UnknownConnection)
    ));
    // Its own open event sees it and may send to it.
    assert_eq!(sockets.of(&a, Some(pending.id)), vec![first.id, pending.id]);
    assert!(
        sockets
            .send(&a, pending.id, WsMessage::text("x"), Some(pending.id))
            .is_ok()
    );
    sockets.accept(pending.id);
    assert_eq!(sockets.of(&a, None), vec![first.id, pending.id]);
}

// ADR 0040 R3 requires the slow close to survive a full data queue.
#[test]
fn room_slow_close_survives_full_frame_queue() {
    let sockets = Sockets::default();
    let owner = actor("room-edge");
    let mut conn = sockets.open(owner.clone()).unwrap();
    sockets.accept(conn.id);
    for _ in 0..SEND_QUEUE {
        assert!(
            sockets
                .send(&owner, conn.id, WsMessage::text("data"), None)
                .is_ok()
        );
    }
    assert!(matches!(
        sockets.send(&owner, conn.id, WsMessage::text("behind"), None),
        Err(SendError::Backpressure)
    ));
    sockets.close(&owner, conn.id, 4802, "slow".into());
    let mut received_close = false;
    while let Ok(outgoing) = conn.outgoing.try_recv() {
        if let Outgoing::Close(4802, _) = outgoing {
            received_close = true;
        }
    }
    assert!(
        received_close,
        "4802 is lost when the 256-frame data queue is full"
    );
}

#[tokio::test]
async fn close_discards_a_full_byte_queue_and_releases_its_budget() {
    let sockets = Sockets::default();
    let owner = actor("slow-bytes");
    let mut conn = sockets.open(owner.clone()).unwrap();
    sockets.accept(conn.id);
    assert!(
        sockets
            .send(
                &owner,
                conn.id,
                WsMessage::binary(vec![0; MAX_QUEUED_BYTES]),
                None
            )
            .is_ok()
    );
    assert!(matches!(
        sockets.send(&owner, conn.id, WsMessage::text("x"), None),
        Err(SendError::Backpressure)
    ));
    sockets.close(&owner, conn.id, 4802, "slow".into());
    sockets.close_all(1012, "shutdown"); // The first close wins.
    assert!(matches!(conn.outgoing.recv().await,
        Some(Outgoing::Close(4802, reason)) if reason == "slow"));
    assert!(conn.outgoing.recv().await.is_none());
    assert_eq!(conn.queued.load(), 0);
    sockets.remove(conn.id);
    assert_eq!(sockets.len(), 0);
}

#[test]
fn an_actors_slots_keep_what_they_were_given_while_one_closes_or_is_pending() {
    let sockets = Sockets::default();
    let owner = actor("keeping");
    let (open, closing, pending) = (
        sockets.open(owner.clone()).unwrap(),
        sockets.open(owner.clone()).unwrap(),
        sockets.open(owner.clone()).unwrap(),
    );
    sockets.accept(open.id);
    sockets.accept(closing.id);
    sockets.close(&owner, closing.id, 1000, "bye".into());
    let first: Keep = Arc::new(());
    // `open` is closed now; `closing` already was; `pending` (not
    // accepted) is not closed, and still keeps it.
    assert_eq!(
        sockets.close_accepted_keeping(&owner, 1012, "moving", &first),
        (1, 3)
    );
    assert_eq!(Arc::strong_count(&first), 2, "kept for the actor");
    assert!(sockets.has_open(&owner), "the pending one is still open");
    // A later attempt replaces it: never fewer holders meanwhile.
    let second: Keep = Arc::new(());
    assert_eq!(
        sockets.close_accepted_keeping(&owner, 1012, "moving", &second),
        (0, 3)
    );
    assert_eq!(Arc::strong_count(&first), 1, "replaced");
    assert_eq!(Arc::strong_count(&second), 2);
    sockets.remove(open.id);
    sockets.remove(closing.id);
    assert_eq!(Arc::strong_count(&second), 2, "kept for the pending one");
    // Accepted, it is an open socket: nothing is kept for it.
    sockets.accept(pending.id);
    assert_eq!(Arc::strong_count(&second), 1, "dropped once none closes");
    sockets.remove(pending.id);
    assert_eq!(sockets.len(), 0);
}

#[test]
fn a_pending_socket_closing_after_the_attempt_keeps_it_until_its_slot_goes() {
    let sockets = Sockets::default();
    let owner = actor("late");
    let pending = sockets.open(owner.clone()).unwrap();
    let keep: Keep = Arc::new(());
    assert_eq!(
        sockets.close_accepted_keeping(&owner, 1012, "moving", &keep),
        (0, 1)
    );
    // Its open hook closes it (an ordinary close), after the attempt.
    sockets.close(&owner, pending.id, 1000, "refused".into());
    assert_eq!(Arc::strong_count(&keep), 2);
    sockets.remove(pending.id);
    assert_eq!(Arc::strong_count(&keep), 1, "dropped with the last slot");
    // Nothing reserved: nothing kept.
    assert_eq!(
        sockets.close_accepted_keeping(&owner, 1012, "moving", &keep),
        (0, 0)
    );
    assert_eq!(Arc::strong_count(&keep), 1);
}

#[test]
fn dropped_writer_releases_queued_and_in_flight_bytes() {
    let sockets = Sockets::default();
    let owner = actor("aborted");
    let mut conn = sockets.open(owner.clone()).unwrap();
    sockets.accept(conn.id);
    for _ in 0..2 {
        assert!(
            sockets
                .send(&owner, conn.id, WsMessage::text("data"), None)
                .is_ok()
        );
    }
    let Outgoing::Message(msg) = conn.outgoing.try_recv().unwrap() else {
        panic!()
    };
    let writing = WritingBytes(Arc::clone(&conn.queued), queued_size(&msg));
    drop(conn.outgoing);
    assert_eq!(conn.queued.load(), 4);
    drop(writing);
    assert_eq!(conn.queued.load(), 0);
}

#[test]
fn queued_bytes_are_capped_per_connection() {
    let sockets = Sockets::default();
    let a = actor("a");
    let mut conn = sockets.open(a.clone()).unwrap();
    sockets.accept(conn.id);
    let big = vec![0u8; MAX_QUEUED_BYTES / 2];
    assert!(
        sockets
            .send(&a, conn.id, WsMessage::binary(big.clone()), None)
            .is_ok()
    );
    assert!(
        sockets
            .send(&a, conn.id, WsMessage::binary(big.clone()), None)
            .is_ok()
    );
    assert!(matches!(
        sockets.send(&a, conn.id, WsMessage::binary(big.clone()), None),
        Err(SendError::Backpressure)
    ));
    // The writer took and wrote one: room again.
    assert!(matches!(conn.outgoing.try_recv(), Ok(Outgoing::Message(_))));
    conn.queued.release(big.len());
    assert!(
        sockets
            .send(&a, conn.id, WsMessage::binary(big), None)
            .is_ok()
    );
    // Another actor cannot reach it.
    assert!(matches!(
        sockets.send(&actor("b"), conn.id, WsMessage::text("x"), None),
        Err(SendError::UnknownConnection)
    ));
}

/// Many slow readers cannot make an app, or the process, hold more
/// queued bytes than its ceiling: past it every `send` is refused with
/// backpressure, whatever socket or actor it is for, and what is held
/// never grows. Writing or closing gives the bytes back.
#[test]
fn queued_bytes_are_bounded_per_app_and_per_process() {
    // Past the floor an empty socket may always queue.
    const MSG: usize = crate::socket_limits::QUEUE_FLOOR + 1024;
    let process = crate::SocketBudget::with_queued_bytes(10_000, 10_000, 64 * MSG);
    let limits = |app: usize| crate::SocketLimits {
        queued_bytes_per_app: Some(app),
        ..Default::default()
    };
    let first = Sockets::new(limits(40 * MSG), Arc::clone(&process));
    let second = Sockets::new(limits(40 * MSG), Arc::clone(&process));
    assert_eq!(first.app_queued().cap(), 40 * MSG);
    // Fifty slow readers on ten actors of the first app, each sent to
    // until refused, and then some.
    let mut conns = Vec::new();
    for i in 0..50 {
        let owner = actor(&format!("a{}", i % 10));
        let conn = first.open(owner.clone()).unwrap();
        first.accept(conn.id);
        conns.push((owner, conn));
    }
    let mut sent = 0;
    let mut refused = 0;
    for round in 0..20 {
        for (owner, conn) in &conns {
            match first.send(owner, conn.id, WsMessage::binary(vec![round; MSG]), None) {
                Ok(()) => sent += 1,
                Err(SendError::Backpressure) => refused += 1,
                Err(SendError::UnknownConnection) => panic!("open"),
            }
            assert!(first.app_queued().in_use() <= 40 * MSG);
        }
    }
    assert_eq!(sent, 40, "the app's ceiling, not 50 sockets of 4 MiB");
    assert_eq!(refused, 50 * 20 - 40);
    assert_eq!(process.queued_bytes().in_use(), 40 * MSG);
    // The second app finds what the process has left, not its own 40.
    let owner = actor("b");
    let other = second.open(owner.clone()).unwrap();
    second.accept(other.id);
    let mut theirs = 0;
    while second
        .send(&owner, other.id, WsMessage::binary(vec![0; MSG]), None)
        .is_ok()
    {
        theirs += 1;
    }
    assert_eq!(theirs, 24, "the process's ceiling is shared");
    assert_eq!(process.queued_bytes().in_use(), 64 * MSG);
    // A ping still goes: it holds no bytes.
    assert!(
        second
            .send(&owner, other.id, WsMessage::Ping(bytes::Bytes::new()), None)
            .is_ok()
    );
    // A writer that took one gives its bytes back...
    let (owner0, conn0) = &mut conns[0];
    let Ok(Outgoing::Message(msg)) = conn0.outgoing.try_recv() else {
        panic!("queued")
    };
    drop(WritingBytes(Arc::clone(&conn0.queued), queued_size(&msg)));
    assert_eq!(process.queued_bytes().in_use(), 63 * MSG);
    // ...and so does a close, which discards what was queued.
    first.close(owner0, conn0.id, 1000, "bye".into());
    while conn0.outgoing.try_recv().is_ok() {}
    // As does a socket that goes with its queue.
    drop(conns);
    assert_eq!(first.app_queued().in_use(), 0);
    assert_eq!(process.queued_bytes().in_use(), 24 * MSG);
    drop(other);
    assert_eq!(process.queued_bytes().in_use(), 0);
}

/// Behind a load balancer every socket has the balancer's address:
/// with the per-client ceiling off, one address reaches the app's
/// ceiling, which then refuses (scope `app`, not `client`); a set
/// ceiling is kept to.
#[test]
fn the_client_ceiling_can_be_set_or_turned_off() {
    const MSG: usize = crate::socket_limits::QUEUE_FLOOR + 1;
    let process = crate::SocketBudget::with_queued_bytes(10_000, 10_000, 80 * MSG);
    let balancer: std::net::IpAddr = "10.0.0.2".parse().unwrap();
    let fill = |limits: crate::SocketLimits| {
        let sockets = Sockets::new(limits, Arc::clone(&process));
        // One socket with room for the app's whole ceiling, sent
        // messages past the floor until refused.
        let q = sockets.queue(1_000 * MSG, None, Some(balancer));
        let mut sent = 0;
        loop {
            match q.charge(MSG) {
                Ok(()) => sent += 1,
                Err(over) => break (sent, over),
            }
        }
    };
    let off = crate::SocketLimits {
        queued_bytes_per_client: Some(0),
        ..Default::default()
    };
    let (sent, over) = fill(off);
    assert_eq!(over, crate::socket_limits::Over::App);
    assert_eq!(sent, 80, "the app's ceiling, not an eighth");
    let set = crate::SocketLimits {
        queued_bytes_per_client: Some(20 * MSG),
        ..Default::default()
    };
    let (sent, over) = fill(set);
    assert_eq!(over, crate::socket_limits::Over::Client);
    assert_eq!(sent, 20, "the set ceiling");
    let (sent, over) = fill(crate::SocketLimits::default());
    assert_eq!(over, crate::socket_limits::Over::Client);
    assert_eq!(sent, 10, "an eighth by default");
    assert_eq!(process.queued_bytes().in_use(), 0);
}

/// One client address cannot take its app's queued bytes from
/// another: it holds an eighth at most. And a socket holding nothing
/// may always queue one small message, even with every shared ceiling
/// reached by others.
#[test]
fn a_client_address_holds_its_share_and_an_empty_socket_one_message() {
    const MSG: usize = crate::socket_limits::QUEUE_FLOOR + 1;
    let process = crate::SocketBudget::with_queued_bytes(10_000, 10_000, 80 * MSG);
    let sockets = Sockets::new(crate::SocketLimits::default(), Arc::clone(&process));
    let greedy: std::net::IpAddr = "192.0.2.1".parse().unwrap();
    let other: std::net::IpAddr = "192.0.2.2".parse().unwrap();
    let open = |name: &str, ip| {
        let conn = sockets
            .open_leg(actor(name), Opener::Outside, None, Some(ip))
            .unwrap();
        sockets.accept(conn.id);
        conn
    };
    // The greedy address: twenty sockets sent to until refused.
    let mut held = Vec::new();
    let mut sent = 0;
    for i in 0..20 {
        let conn = open(&format!("g{i}"), greedy);
        while sockets
            .send(
                &actor(&format!("g{i}")),
                conn.id,
                WsMessage::binary(vec![0; MSG]),
                None,
            )
            .is_ok()
        {
            sent += 1;
        }
        held.push(conn);
    }
    assert_eq!(sent, 10, "an eighth of the app's 80 messages");
    // Another address is not held back.
    let fair = open("fair", other);
    for _ in 0..10 {
        assert!(
            sockets
                .send(
                    &actor("fair"),
                    fair.id,
                    WsMessage::binary(vec![0; MSG]),
                    None
                )
                .is_ok()
        );
    }
    // Fill the app to its ceiling from many addresses...
    let mut more = Vec::new();
    for i in 0..20u8 {
        let ip: std::net::IpAddr = format!("198.51.100.{i}").parse().unwrap();
        let name = format!("m{i}");
        let conn = open(&name, ip);
        while sockets
            .send(
                &actor(&name),
                conn.id,
                WsMessage::binary(vec![0; MSG]),
                None,
            )
            .is_ok()
        {}
        more.push(conn);
    }
    assert!(process.queued_bytes().in_use() >= 80 * MSG - MSG);
    // ...and a socket holding nothing still sends one small message,
    // one only, and nothing big.
    let quiet = open("quiet", "203.0.113.9".parse().unwrap());
    let small = WsMessage::binary(vec![0; crate::socket_limits::QUEUE_FLOOR]);
    assert!(matches!(
        sockets.send(
            &actor("quiet"),
            quiet.id,
            WsMessage::binary(vec![0; MSG]),
            None
        ),
        Err(SendError::Backpressure)
    ));
    assert!(
        sockets
            .send(&actor("quiet"), quiet.id, small.clone(), None)
            .is_ok()
    );
    assert!(matches!(
        sockets.send(&actor("quiet"), quiet.id, small, None),
        Err(SendError::Backpressure)
    ));
    drop((held, fair, more, quiet));
    assert_eq!(process.queued_bytes().in_use(), 0);
    assert_eq!(sockets.app_queued().in_use(), 0);
}

#[test]
fn sockets_per_actor_are_capped() {
    const CAP: usize = 2;
    let sockets = Sockets::new(
        crate::SocketLimits {
            per_actor: CAP,
            ..Default::default()
        },
        crate::SocketBudget::new(3, 3),
    );
    let a = actor("a");
    for _ in 0..CAP {
        sockets.open(a.clone()).unwrap();
    }
    assert!(matches!(sockets.open(a.clone()), Err(OpenError::ActorFull)));
    assert!(
        sockets.open(actor("b")).is_ok(),
        "other actors are not affected"
    );
    assert_eq!(sockets.len(), CAP + 1);
}

#[test]
fn closing_sockets_keep_their_capacity_until_the_close_event_finishes() {
    const CAP: usize = 2;
    let sockets = Sockets::new(
        crate::SocketLimits {
            per_actor: CAP,
            ..Default::default()
        },
        crate::SocketBudget::new(3, 3),
    );
    let a = actor("a");
    let first = sockets.open(a.clone()).unwrap();
    sockets.accept(first.id);
    for _ in 1..CAP {
        sockets.open(a.clone()).unwrap();
    }
    sockets.close(&a, first.id, 1000, "done".into());
    assert_eq!(sockets.len(), CAP);
    assert!(matches!(sockets.can_open(&a), Err(OpenError::ActorFull)));
    assert!(sockets.of(&a, Some(first.id)).is_empty());
    sockets.accept(first.id);
    assert!(sockets.of(&a, None).is_empty());
    assert!(matches!(
        sockets.send(&a, first.id, WsMessage::text("late"), Some(first.id)),
        Err(SendError::UnknownConnection)
    ));
    sockets.remove(first.id);
    assert!(sockets.can_open(&a).is_ok());
}

#[test]
fn a_delete_marks_its_actors_sockets_but_not_one_being_opened() {
    let sockets = Sockets::default();
    let (a, b) = (actor("a"), actor("b"));
    let mut open = sockets.open(a.clone()).unwrap();
    sockets.accept(open.id);
    // The client closed it; its close event has not run yet.
    let closing = sockets.open(a.clone()).unwrap();
    sockets.accept(closing.id);
    sockets.begin_close(closing.id);
    let mut pending = sockets.open(a.clone()).unwrap();
    let other = sockets.open(b.clone()).unwrap();
    sockets.accept(other.id);
    sockets.close_deleted(&a, 1000, "actor deleted");
    assert!(matches!(
        open.outgoing.try_recv(),
        Ok(Outgoing::Close(1000, _))
    ));
    assert!(sockets.deleted(open.id));
    assert!(sockets.deleted(closing.id));
    assert!(!sockets.deleted(pending.id), "its open decides");
    assert!(matches!(
        pending.outgoing.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert!(!sockets.deleted(other.id));
    // Gone from the registry: nothing to skip.
    sockets.remove(open.id);
    assert!(!sockets.deleted(open.id));
}

#[test]
fn a_peer_close_hides_the_connection_without_releasing_its_slot() {
    let sockets = Sockets::default();
    let a = actor("a");
    let mut opened = sockets.open(a.clone()).unwrap();
    sockets.accept(opened.id);
    sockets.begin_close(opened.id);
    assert_eq!(sockets.len(), 1);
    assert!(sockets.of(&a, Some(opened.id)).is_empty());
    assert!(matches!(
        opened.outgoing.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
    sockets.remove(opened.id);
    assert_eq!(sockets.len(), 0);
}

#[test]
fn closing_an_actors_sockets_leaves_other_actors_alone() {
    let sockets = Sockets::default();
    let (a, b) = (actor("a"), actor("b"));
    let mut first = sockets.open(a.clone()).unwrap();
    sockets.accept(first.id);
    // Pending: its open event has not run yet. Closed too.
    let mut pending = sockets.open(a.clone()).unwrap();
    let mut other = sockets.open(b.clone()).unwrap();
    sockets.accept(other.id);
    assert_eq!(sockets.owners().len(), 2);
    assert_eq!(sockets.close_owner(&a, 1012, "moved"), 2);
    assert_eq!(sockets.close_owner(&a, 1012, "moved"), 0, "closed once");
    for conn in [&mut first, &mut pending] {
        assert!(matches!(
            conn.outgoing.try_recv(),
            Ok(Outgoing::Close(1012, _))
        ));
    }
    assert!(matches!(
        other.outgoing.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(sockets.of(&b, None), vec![other.id]);
    // Slots stay until each close event ran.
    assert_eq!(sockets.reserved_by(&a), 2);
}

#[test]
fn shutdown_closes_senders_but_keeps_slots_until_tasks_finish() {
    let sockets = Sockets::default();
    let a = actor("a");
    let mut opened = sockets.open(a.clone()).unwrap();
    sockets.accept(opened.id);
    sockets.close_all(1012, "shutdown");
    assert_eq!(sockets.len(), 1);
    assert!(sockets.of(&a, None).is_empty());
    assert!(matches!(
        opened.outgoing.try_recv(),
        Ok(Outgoing::Close(1012, _))
    ));
    assert!(matches!(
        opened.outgoing.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
    sockets.remove(opened.id);
    assert_eq!(sockets.len(), 0);
}

#[test]
fn a_handshake_is_checked_whole() {
    use hyper::header::{CONNECTION, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_VERSION, UPGRADE};
    let good = || {
        let mut h = hyper::HeaderMap::new();
        h.insert(CONNECTION, "keep-alive, Upgrade".parse().unwrap());
        h.insert(UPGRADE, "websocket".parse().unwrap());
        h.insert(SEC_WEBSOCKET_VERSION, "13".parse().unwrap());
        h.insert(
            SEC_WEBSOCKET_KEY,
            "dGhlIHNhbXBsZSBub25jZQ==".parse().unwrap(),
        );
        h
    };
    let get = hyper::Method::GET;
    let v11 = hyper::Version::HTTP_11;
    assert_eq!(
        handshake_key(&get, v11, &good()),
        Some("dGhlIHNhbXBsZSBub25jZQ==")
    );
    assert_eq!(handshake_key(&get, hyper::Version::HTTP_10, &good()), None);
    assert_eq!(handshake_key(&get, hyper::Version::HTTP_2, &good()), None);
    assert_eq!(handshake_key(&hyper::Method::POST, v11, &good()), None);
    type Change = fn(&mut hyper::HeaderMap);
    let broken: [(&str, Change); 8] = [
        ("no connection upgrade", |h| {
            h.insert(CONNECTION, "close".parse().unwrap());
        }),
        ("no websocket upgrade", |h| {
            h.insert(UPGRADE, "h2c".parse().unwrap());
        }),
        ("two versions", |h| {
            h.append(SEC_WEBSOCKET_VERSION, "13".parse().unwrap());
        }),
        ("two keys", |h| {
            h.append(
                SEC_WEBSOCKET_KEY,
                "dGhlIHNhbXBsZSBub25jZQ==".parse().unwrap(),
            );
        }),
        ("short key", |h| {
            h.insert(SEC_WEBSOCKET_KEY, "x".parse().unwrap());
        }),
        ("15 bytes", |h| {
            h.insert(SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25j".parse().unwrap());
        }),
        ("not base64", |h| {
            h.insert(
                SEC_WEBSOCKET_KEY,
                "dGhlIHNhbXBsZSBub25j*Q==".parse().unwrap(),
            );
        }),
        ("old version", |h| {
            h.insert(SEC_WEBSOCKET_VERSION, "8".parse().unwrap());
        }),
    ];
    for (what, change) in broken {
        let mut h = good();
        change(&mut h);
        assert_eq!(handshake_key(&get, v11, &h), None, "{what}");
    }
    // Upgrade is a list too: a protocol beside websocket, or several
    // fields, is still a handshake; without the websocket token it is
    // not.
    let mut h = good();
    h.insert(UPGRADE, "h2c, WebSocket".parse().unwrap());
    assert!(handshake_key(&get, v11, &h).is_some());
    let mut h = good();
    h.insert(UPGRADE, "h2c".parse().unwrap());
    h.append(UPGRADE, "websocket".parse().unwrap());
    assert!(handshake_key(&get, v11, &h).is_some());
    let mut h = good();
    h.insert(UPGRADE, "h2c, websocket2".parse().unwrap());
    assert_eq!(handshake_key(&get, v11, &h), None);
    // The key's encoding is canonical: its last character carries two
    // bits and four zero bits ("Q" here, "R" sets a stray one).
    for (key, ok) in [
        ("dGhlIHNhbXBsZSBub25jZQ==", true),
        ("AAAAAAAAAAAAAAAAAAAAAA==", true),
        ("/////////////////////w==", true),
        ("dGhlIHNhbXBsZSBub25jZR==", false),
        ("/////////////////////x==", false),
        ("dGhlIHNhbXBsZSBub25jZQ=", false),
        ("dGhlIHNhbXBsZSBub25jZQ===", false),
    ] {
        assert_eq!(sixteen_bytes_base64(key), ok, "{key}");
    }
    // Connection tokens may span several header lines.
    let mut h = good();
    h.insert(CONNECTION, "keep-alive".parse().unwrap());
    h.append(CONNECTION, "upgrade".parse().unwrap());
    assert!(handshake_key(&get, v11, &h).is_some());
}

#[test]
fn channel_payload_limit_only_rejects_the_oversized_send() {
    let sockets = Sockets::default();
    let owner = actor("room");
    let allowance = crate::channels::Allowance::new(16 << 20, 32);
    let channel = || {
        sockets
            .open_leg(
                owner.clone(),
                Opener::Front,
                Some(allowance.channel()),
                None,
            )
            .unwrap()
    };
    let first = channel();
    let mut sibling = channel();
    sockets.accept(sibling.id);
    let send = |id, msg| sockets.send(&owner, id, msg, Some(first.id));
    let max = 1 << 20;
    assert!(send(first.id, WsMessage::binary(vec![0; max])).is_ok());
    let over = WsMessage::text("a".repeat(max + 1));
    assert!(matches!(
        send(first.id, over.clone()),
        Err(SendError::Backpressure)
    ));
    assert_eq!(first.queued.load(), max);
    sockets.accept(first.id);
    assert!(matches!(
        send(first.id, WsMessage::binary(vec![0; max + 1])),
        Err(SendError::Backpressure)
    ));
    let ok = WsMessage::text("still here");
    assert!(send(sibling.id, ok.clone()).is_ok());
    assert!(matches!(sibling.outgoing.try_recv(), Ok(Outgoing::Message(msg)) if msg == ok));
    let plain = sockets.open(owner).unwrap();
    sockets.accept(plain.id);
    assert!(sockets.send(&actor("room"), plain.id, over, None).is_ok());
}
