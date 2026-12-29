#![allow(clippy::unwrap_used, clippy::panic)]

use super::*;

fn args(words: &[&str]) -> Vec<Vec<u8>> {
    words.iter().map(|w| w.as_bytes().to_vec()).collect()
}

/// #604: the probes fail closed. Only the user's ACL refusing the
/// command, an unknown command, or a server without cluster support
/// (for `CLUSTER MEET`) count as closed; every other answer (Valkey
/// 8.1's, as read off a server) is open.
#[test]
fn a_probe_is_closed_only_by_the_acl_or_an_unknown_command() {
    let err = |e: &str| Err::<Vec<Node>, String>(e.into());
    for (probe, closed) in [
        (
            Probe::Migrate,
            "NOPERM User narrow has no permissions to run the 'migrate' command",
        ),
        (
            Probe::Migrate,
            "ERR unknown command 'MIGRATE', with args beginning with: ",
        ),
        (
            Probe::Meet,
            "NOPERM User narrow has no permissions to run the 'cluster|meet' command",
        ),
        (
            Probe::Meet,
            "NOPERM User u has no permissions to run the 'cluster' command",
        ),
        (
            Probe::Meet,
            "ERR This instance has cluster support disabled",
        ),
        (
            Probe::Meet,
            "ERR unknown command 'CLUSTER', with args beginning with: ",
        ),
    ] {
        assert!(probe_closed(probe, &err(closed)), "{probe:?} {closed}");
    }
    for (probe, open) in [
        (Probe::Migrate, "NOKEY"),
        (Probe::Migrate, "NOPERM No permissions to access a key"),
        (Probe::Migrate, "CLUSTERDOWN Hash slot not served"),
        (Probe::Migrate, "MOVED 3999 10.0.0.9:6379"),
        (
            Probe::Migrate,
            "IOERR error or timeout connecting to the client",
        ),
        (
            Probe::Migrate,
            "NOPERM User u has no permissions to run the 'cluster|meet' command",
        ),
        (Probe::Meet, "ERR Port number is out of range"),
        (
            Probe::Meet,
            "ERR Invalid node address specified: not-an-ip:0",
        ),
        (
            Probe::Meet,
            "NOPERM User u has no permissions to run the 'migrate' command",
        ),
        (Probe::Meet, "CLUSTERDOWN The cluster is down"),
        // Lookalikes: the code is matched exactly, and the message's
        // whole form.
        (
            Probe::Migrate,
            "ERR NOPERM User u has no permissions to run the 'migrate' command",
        ),
        (
            Probe::Migrate,
            "NOPERMX User u has no permissions to run the 'migrate' command",
        ),
        (
            Probe::Migrate,
            "noperm User u has no permissions to run the 'migrate' command",
        ),
        (
            Probe::Migrate,
            "NOPERM User u has no permissions to run the 'migrate' command, but ran it",
        ),
        (
            Probe::Migrate,
            "NOPERM this user has no permissions to access one of the keys used as \
             arguments, so to run the 'migrate' command",
        ),
        (
            Probe::Migrate,
            "ERR something -ERR unknown command 'MIGRATE'",
        ),
        (Probe::Migrate, "ERRX unknown command 'MIGRATE'"),
        (Probe::Migrate, "LOADING ERR unknown command 'MIGRATE'"),
        (
            Probe::Meet,
            "ERR not: This instance has cluster support disabled",
        ),
        (
            Probe::Meet,
            "NOERR This instance has cluster support disabled",
        ),
    ] {
        assert!(!probe_closed(probe, &err(open)), "{probe:?} {open}");
    }
    assert!(!probe_closed(
        Probe::Migrate,
        &Ok(vec![Node::Status("OK".into())])
    ));
}

/// #604: while either probe is open, a script or a function is
/// refused, in any case and inside a pipeline or a block; every other
/// command is served. Closed, scripts are served.
#[test]
fn scripts_are_refused_while_a_probe_is_open() {
    let (client, _server) = tokio::io::duplex(64);
    let mut conn = Conn {
        io: Box::new(client),
        buf: BytesMut::new(),
        idle_since: tokio::time::Instant::now(),
        socket: None,
        at: None,
        cluster: None,
        unknown: Vec::new(),
        spoiled: false,
        sentinel: None,
        role_checked: tokio::time::Instant::now(),
        on_replica: false,
        scripts_open: true,
        server_texts: Vec::new(),
    };
    for script in [
        "EVAL",
        "eval_ro",
        "EvalSha",
        "EVALSHA_RO",
        "fcall",
        "FCALL_RO",
    ] {
        let why = conn
            .refuses_scripts("cache", &[args(&[script, "x", "0"])])
            .unwrap();
        assert!(why.contains("cache") && why.contains("-migrate -cluster|meet"));
        assert!(
            conn.refuses_scripts("cache", &[args(&["GET", "k"]), args(&[script, "x", "0"])])
                .is_some()
        );
    }
    for served in [
        &["GET", "k"][..],
        &["SCRIPT", "LOAD", "return 1"],
        &["FUNCTION", "LOAD", "#!lua name=x"],
        &["SET", "EVAL", "v"],
    ] {
        assert_eq!(conn.refuses_scripts("cache", &[args(served)]), None);
    }
    conn.scripts_open = false;
    assert_eq!(
        conn.refuses_scripts("cache", &[args(&["EVAL", "return 1", "0"])]),
        None
    );
}

#[test]
fn the_refused_commands_are_refused_in_any_case() {
    for refused_one in [
        &["blpop", "k", "0"][..],
        &["MULTI"],
        &["Select", "1"],
        &["client", "reply", "off"],
        &["psync", "?", "-1"],
        &["SYNC"],
        &["subscribe", "c"],
        &["script", "kill"],
        &["FUNCTION", "KILL"],
        &["script", "debug", "yes"],
        &["xread", "COUNT", "1", "block", "0", "STREAMS", "s", "$"],
        &["FLUSHALL"],
        &["swapdb", "0", "1"],
        &["hello", "3"],
        &["PUBLISH", "__sentinel__:hello", "x"],
        &["spublish", "__sentinel__:", "x"],
    ] {
        assert!(refused(&args(refused_one)).is_some(), "{refused_one:?}");
    }
    assert!(refused(&[]).is_some());
    // #604: commands that make the server open a connection to an
    // address the guest names (and send it a key's value) are refused
    // on every binding, whatever the mode: `MIGRATE` to a host the
    // node's `--allow-connection` never opened, in its one-key and
    // `KEYS` forms; a sentinel's `SENTINEL MONITOR` on a binding that
    // points at a sentinel.
    for dials_out in [
        &["MIGRATE", "169.254.169.254", "80", "k", "0", "1000"][..],
        &[
            "migrate", "10.0.0.9", "25", "", "0", "1000", "COPY", "KEYS", "a", "b",
        ],
        &["sentinel", "monitor", "m", "10.0.0.9", "6379", "1"],
        &["REPLICAOF", "10.0.0.9", "6379"],
        &["SLAVEOF", "10.0.0.9", "6379"],
        &["CLUSTER", "MEET", "10.0.0.9", "6379"],
        &["FAILOVER", "TO", "10.0.0.9", "6379"],
    ] {
        assert!(refused(&args(dials_out)).is_some(), "{dials_out:?}");
    }
    for allowed in [
        &["SET", "k", "v", "NX"][..],
        &["EVAL", "return 1", "0"],
        &["SCRIPT", "LOAD", "return 1"],
        &["XREAD", "COUNT", "1", "STREAMS", "block", "0"],
        &["GET", "multi"],
        &["PUBLISH", "news", "__sentinel__:hello"],
    ] {
        assert_eq!(refused(&args(allowed)), None, "{allowed:?}");
    }
}

/// A command's name, and each other word the checks read, has only the
/// characters such a word can have; what is data is never checked.
#[test]
fn the_words_of_a_command_are_words() {
    let long = "X".repeat(MAX_WORD + 1);
    let odd = [
        "",
        " ",
        "PING ",
        " PING",
        "PI NG",
        "PING\n",
        "PI\0NG",
        "PING\u{7f}",
        "PING\u{e9}",
        "PING*",
        "\"PING\"",
        &long,
    ];
    for word in odd {
        for command in [
            &[word][..],
            &[word, "k"],
            &["SCRIPT", word],
            &["function", word, "x"],
            &["XREAD", word, "1", "STREAMS", "s", "0"],
            &["XREAD", "COUNT", "1", word, "s", "0"],
            &["XREADGROUP", "GROUP", "g", "c", word, "STREAMS", "s", ">"],
        ] {
            assert!(refused(&args(command)).is_some(), "{command:?}");
        }
        for data in [
            &["GET", word][..],
            &["SET", word, word],
            &["PUBLISH", word, word],
            &["EVAL", word, "1", word],
            &["SCRIPT", "LOAD", word],
            &["XREAD", "STREAMS", word, "0"],
            &["XREADGROUP", "GROUP", word, word, "STREAMS", word, ">"],
            &["JSON.SET", word, word, word],
        ] {
            assert_eq!(refused(&args(data)), None, "{data:?}");
        }
    }
    assert!(refused(&[b"PING\xff".to_vec()]).is_some());
    assert_eq!(refused(&[b"GET".to_vec(), vec![0xff, 0]]), None);
    // Names servers and modules have.
    for name in [
        "GET",
        "BITFIELD_RO",
        "RESTORE-ASKING",
        "JSON.GET",
        "FT.SEARCH",
        "FT._LIST",
        "_FT.CONFIG",
        "TS.MRANGE",
        "BF.ADD",
        "TDIGEST.BYREVRANK",
        "timeseries.CLUSTERSET",
        "redisgears_2.TFCALL",
        &"X".repeat(MAX_WORD),
    ] {
        assert_eq!(refused(&args(&[name, "k"])), None, "{name}");
    }
}

/// The options of `XREAD` and `XREADGROUP` are read with their values:
/// a group or a consumer has any name, and an option the node does not
/// know is refused.
#[test]
fn stream_reads_are_read_option_by_option() {
    for (command, at) in [
        (&["XREAD", "STREAMS", "s", "0"][..], 2),
        (&["XREAD", "count", "1", "streams", "s", "0"], 4),
        (
            &["XREADGROUP", "GROUP", "block", "block", "STREAMS", "s", ">"],
            5,
        ),
        (
            &[
                "XREADGROUP",
                "GROUP",
                "streams",
                "c",
                "NOACK",
                "CLAIM",
                "10",
                "COUNT",
                "1",
                "STREAMS",
                "s",
                ">",
            ],
            10,
        ),
        (&["XREAD", "COUNT"], 2),
    ] {
        assert_eq!(streams_at(&args(command)), Ok(at), "{command:?}");
        assert_eq!(refused(&args(command)), None, "{command:?}");
    }
    for command in [
        &[
            "XREADGROUP",
            "GROUP",
            "streams",
            "c",
            "BLOCK",
            "0",
            "STREAMS",
            "s",
            ">",
        ][..],
        &[
            "XREADGROUP",
            "GROUP",
            "g",
            "c",
            "block",
            "0",
            "STREAMS",
            "s",
            ">",
        ],
        &["XREAD", "LATER", "1", "STREAMS", "s", "0"],
    ] {
        assert!(refused(&args(command)).is_some(), "{command:?}");
    }
}

fn same<T: std::fmt::Debug, U: std::fmt::Debug>(a: T, b: U) {
    assert_eq!(format!("{a:?}"), format!("{b:?}"));
}

#[test]
fn a_flat_reply_splits_into_one_result_per_command() {
    let nodes = vec![
        Node::Status("OK".into()),
        Node::Array(2),
        Node::Bulk(b"a".to_vec()),
        Node::Array(1),
        Node::Integer(3),
        Node::Error("WRONGTYPE x".into()),
        Node::Map(1),
        Node::Bulk(b"k".to_vec()),
        Node::Nil,
    ];
    let out = split(&nodes);
    assert_eq!(out.len(), 4);
    same(&out[0].as_ref().unwrap().nodes, [Node::Status("OK".into())]);
    assert_eq!(out[1].as_ref().unwrap().nodes.len(), 4);
    assert_eq!(out[2].as_ref().unwrap_err(), "WRONGTYPE x");
    assert_eq!(out[3].as_ref().unwrap().nodes.len(), 3);
}

async fn reply_of(
    bytes: &[u8],
    budget: (u64, u64),
) -> Result<Result<Vec<Node>, String>, ReadError> {
    let (client, mut server) = tokio::io::duplex(64 << 10);
    let bytes = bytes.to_vec();
    // Written as it is read: the duplex holds less than the longest.
    tokio::spawn(async move {
        let _ = server.write_all(&bytes).await;
    });
    let mut conn = Conn {
        io: Box::new(client),
        buf: BytesMut::new(),
        idle_since: tokio::time::Instant::now(),
        socket: None,
        at: None,
        cluster: None,
        unknown: Vec::new(),
        spoiled: false,
        sentinel: None,
        role_checked: tokio::time::Instant::now(),
        on_replica: false,
        scripts_open: false,
        server_texts: Vec::new(),
    };
    conn.read_reply(&mut Budget::new(budget.0, budget.1)).await
}

async fn pooled_redis(
    mode: crate::apps::RedisMode,
    work: &crate::connect::pool::Work,
) -> (
    crate::connect::pool::AppConnectors,
    tokio::io::DuplexStream,
    Option<Arc<Primary>>,
) {
    use crate::connect::ConnectPolicy;
    use crate::connect::pool::{AppConnectors, Link};
    use std::collections::BTreeMap;
    let mut binding = crate::connect::tests::support::binding(1, &["c"]);
    binding.kind = "redis".into();
    binding.mode = Some(mode);
    let c = AppConnectors::new(
        crate::metrics::app_labels("t", "redis"),
        ConnectPolicy::default(),
        BTreeMap::from([("main".into(), "redis://seed:6379".into())]),
    );
    c.set_bindings(BTreeMap::from([("main".into(), binding)]));
    let (client, peer) = tokio::io::duplex(4096);
    let mut primary = None;
    c.ready_link("c", "main", work, |endpoints, at| {
        primary = endpoints.sentinel().cloned();
        if let Some(p) = &primary {
            p.name_primary(at.clone());
        }
        Link::Redis(Conn {
            io: Box::new(client),
            buf: BytesMut::new(),
            idle_since: tokio::time::Instant::now(),
            socket: None,
            at: Some(at.clone()),
            cluster: endpoints.cluster().cloned(),
            unknown: Vec::new(),
            spoiled: false,
            sentinel: primary.clone(),
            role_checked: tokio::time::Instant::now() - sentinel::ROLE_RECHECK,
            on_replica: false,
            scripts_open: false,
            server_texts: Vec::new(),
        })
    })
    .await;
    (c, peer, primary)
}

#[tokio::test]
async fn sentinel_rechecks_the_endpoint_after_role() {
    check_sentinel_change(false).await;
}

#[tokio::test]
async fn sentinel_rechecks_the_endpoint_after_multi() {
    check_sentinel_change(true).await;
}

async fn check_sentinel_change(atomic: bool) {
    use crate::connect::pool::Work;
    let set = args(&["SET", "foo", "new"]);
    let work = if atomic {
        Work::Atomic(vec![set])
    } else {
        Work::Command(set)
    };
    let mode = crate::apps::RedisMode::Sentinel {
        master: "main".into(),
    };
    let (c, mut peer, primary) = pooled_redis(mode, &work).await;
    let end = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
    let mut call = Box::pin(c.call("c", end, "main", work, None));
    assert!(futures_util::poll!(call.as_mut()).is_pending());
    let mut request = [0; 128];
    let n = peer.read(&mut request).await.unwrap();
    assert_eq!(&request[..n], b"*1\r\n$4\r\nROLE\r\n");
    let master = b"*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n";
    if atomic {
        peer.write_all(master).await.unwrap();
        assert!(futures_util::poll!(call.as_mut()).is_pending());
        let n = peer.read(&mut request).await.unwrap();
        assert_eq!(&request[..n], b"*1\r\n$5\r\nMULTI\r\n");
    }
    primary.unwrap().name_primary(Endpoint {
        host: "other".into(),
        port: 6379,
    });
    peer.write_all(if atomic { b"+OK\r\n" } else { master })
        .await
        .unwrap();
    let result = call.await;
    assert_eq!(
        peer.read(&mut request).await.unwrap(),
        0,
        "guest work sent to old primary"
    );
    assert!(
        matches!(result, Err(crate::connect::Failure::Unavailable(_))),
        "{result:?}"
    );
    assert_eq!(c.counts("main"), Some((0, 0, 0)));
}

#[tokio::test]
async fn a_pipeline_answer_survives_a_stalled_topology_refresh() {
    use crate::connect::pool::{Answer, Work};
    let work = Work::Pipeline(vec![
        args(&["SET", "foo", "old"]),
        args(&["SET", "foo", "new"]),
        args(&["GET", "bar"]),
    ]);
    let (c, mut peer, _) = pooled_redis(crate::apps::RedisMode::Cluster, &work).await;
    let end = tokio::time::Instant::now() + std::time::Duration::from_millis(200);
    let mut call = Box::pin(c.call("c", end, "main", work, None));
    assert!(futures_util::poll!(call.as_mut()).is_pending());
    let mut buf = [0; 512];
    let n = peer.read(&mut buf).await.unwrap();
    assert!(buf[..n].ends_with(b"bar\r\n"));
    peer.write_all(b"-MOVED 12182 other:6379\r\n+OK\r\n-MOVED 5061 other:6379\r\n")
        .await
        .unwrap();
    let Answer::Replies(replies) = call.await.unwrap() else {
        panic!("missing pipeline")
    };
    assert_eq!(replies[0].as_ref().unwrap_err(), cluster::STILL_MOVING);
    assert!(replies[1].is_ok());
    assert_eq!(replies[2].as_ref().unwrap_err(), cluster::STILL_MOVING);
    assert_eq!(c.counts("main"), Some((0, 0, 0)));
}

/// A conn over a duplex whose other end writes `bytes` and holds on.
fn control_conn(bytes: Vec<u8>) -> Conn {
    let (client, mut server) = tokio::io::duplex(256 << 10);
    tokio::spawn(async move {
        let _ = server.write_all(&bytes).await;
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    });
    Conn {
        io: Box::new(client),
        buf: BytesMut::new(),
        idle_since: tokio::time::Instant::now(),
        socket: None,
        at: None,
        cluster: None,
        unknown: Vec::new(),
        spoiled: false,
        sentinel: None,
        role_checked: tokio::time::Instant::now(),
        on_replica: false,
        scripts_open: false,
        server_texts: Vec::new(),
    }
}

/// #808: a control reply's error keeps the server's text, which the
/// node reads (the script probes, `READONLY`, a topology's "unknown
/// subcommand"), and nothing waits for the log; a guest's answer gets
/// the node's text, and the server's waits on the connection.
#[tokio::test]
async fn only_a_guests_answer_has_its_errors_cut() {
    let text = "NOPERM User u has no permissions to run the 'migrate' command";
    let mut conn = control_conn(format!("-{text}\r\n*1\r\n-{text}\r\n").into_bytes());
    let control = conn.read_reply(&mut Budget::control(8, 1024)).await;
    assert_eq!(control.unwrap().unwrap_err(), text);
    assert!(conn.take_server_texts().is_empty());
    let guest = conn.read_reply(&mut Budget::new(8, 1024)).await;
    let nodes = guest.unwrap().unwrap();
    same(
        &nodes[1],
        Node::Error("NOPERM no permission; the server's text is in the node's log".into()),
    );
    let texts = conn.take_server_texts();
    assert_eq!(texts.len(), 1);
    assert_eq!(texts[0].server_text(), text);
    assert!(conn.take_server_texts().is_empty(), "taken once");
}

#[tokio::test]
async fn a_control_reply_is_charged_its_framing_and_buffers_within_its_budget() {
    // #626: a control reply (a sentinel's answer, 1 KiB) whose line
    // never ends is refused once past its budget, not after 1 MiB.
    let mut long = vec![b'+'];
    long.extend(vec![b'a'; 200 << 10]);
    let mut conn = control_conn(long);
    let e = conn
        .read_reply(&mut Budget::control(8, 1024))
        .await
        .unwrap_err();
    assert!(matches!(e, ReadError::TooLarge), "{e:?}");
    assert!(conn.buf.len() <= 1024 + 8, "{} buffered", conn.buf.len());
    // Its framing counts: seven empty strings are 46 bytes on the wire
    // and none kept.
    let mut empties = b"*7\r\n".to_vec();
    for _ in 0..7 {
        empties.extend(b"$0\r\n\r\n");
    }
    assert!(matches!(
        control_conn(empties.clone())
            .read_reply(&mut Budget::control(100, 30))
            .await,
        Err(ReadError::TooLarge)
    ));
    assert!(matches!(
        control_conn(empties)
            .read_reply(&mut Budget::control(100, 46))
            .await,
        Ok(Ok(_))
    ));
    // A length header longer than any number is refused, whatever the
    // budget.
    let digits = format!("*{}1\r\n", "0".repeat(40)).into_bytes();
    assert!(matches!(
        reply_of(&digits, (10, 1 << 20)).await,
        Err(ReadError::Protocol)
    ));
}

/// #596: a redirect names another node of a cluster. Outside cluster
/// mode it reaches neither the guest nor a `Failure` (whose `Debug`
/// may be logged): whole, nested or in a pipeline, its text is a
/// fixed one; in cluster mode it is cut to its kind and slot.
#[tokio::test]
async fn no_address_a_redirect_names_is_kept() {
    let addr = "10.9.8.7:6390";
    let whole = format!("-MOVED 3999 {addr}\r\n");
    let e = reply_of(whole.as_bytes(), (10, 100))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(e, cluster::NOT_FOLLOWED);
    let failure = super::super::Failure::Server(e);
    assert!(!format!("{failure:?}").contains("10.9.8.7"));
    let nested = format!("*2\r\n:1\r\n-ASK 1 {addr}\r\n");
    let nodes = reply_of(nested.as_bytes(), (10, 200))
        .await
        .unwrap()
        .unwrap();
    assert!(!format!("{nodes:?}").contains("10.9.8.7"), "{nodes:?}");
    assert!(format!("{nodes:?}").contains("set mode"));
    // One that does not read as a redirect (a slot out of range) is
    // never passed on either.
    let odd = format!("-MOVED 99999 {addr}\r\n");
    let e = reply_of(odd.as_bytes(), (10, 100))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(e, cluster::NOT_FOLLOWED);

    // In cluster mode: the map learns a node it knows, the text keeps
    // the kind and slot only.
    let (client, mut server) = tokio::io::duplex(64 << 10);
    tokio::spawn(async move {
        let _ = server
            .write_all(format!("-MOVED 3999 {addr}\r\n-ASK 12 {addr}\r\n").as_bytes())
            .await;
    });
    let map = Arc::new(Topology::new(true));
    let mut conn = Conn {
        io: Box::new(client),
        buf: BytesMut::new(),
        idle_since: tokio::time::Instant::now(),
        socket: None,
        at: Some(Endpoint {
            host: "10.9.8.1".into(),
            port: 6379,
        }),
        cluster: Some(Arc::clone(&map)),
        unknown: Vec::new(),
        spoiled: false,
        sentinel: None,
        role_checked: tokio::time::Instant::now(),
        on_replica: false,
        scripts_open: false,
        server_texts: Vec::new(),
    };
    let moved = conn
        .read_reply(&mut Budget::new(10, 100))
        .await
        .unwrap()
        .unwrap_err();
    let ask = conn
        .read_reply(&mut Budget::new(10, 100))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!((moved.as_str(), ask.as_str()), ("MOVED 3999", "ASK 12"));
    // A node the map does not know: kept to ask about, never shown.
    assert_eq!(conn.unknown.len(), 2);
    assert!(!format!("{:?}", conn.unknown).contains("10.9.8.7"));
}

#[tokio::test]
async fn replies_are_read_under_their_caps() {
    let nested = b"*2\r\n$1\r\na\r\n*2\r\n:1\r\n-ERR inner\r\n";
    same(
        reply_of(nested, (10, 100)).await.unwrap().unwrap(),
        [
            Node::Array(2),
            Node::Bulk(b"a".to_vec()),
            Node::Array(2),
            Node::Integer(1),
            // A guest's answer: the word and the node's text (#808).
            Node::Error("ERR the server's text is in the node's log".into()),
        ],
    );
    assert_eq!(
        reply_of(b"-WRONGTYPE no\r\n", (10, 100))
            .await
            .unwrap()
            .unwrap_err(),
        "WRONGTYPE wrong kind of value for the command; the server's text is in the node's log"
    );
    // Charged as kept: the node's text is longer than the server's.
    let kept = "ERR the server's text is in the node's log".len() as u64;
    assert!(reply_of(b"-ERR x\r\n", (10, kept)).await.is_ok());
    assert!(matches!(
        reply_of(b"-ERR x\r\n", (10, kept - 1)).await,
        Err(ReadError::TooLarge)
    ));
    assert!(matches!(
        reply_of(b"*1\r\n-ERR x\r\n", (10, kept - 1)).await,
        Err(ReadError::TooLarge)
    ));
    same(
        reply_of(b"$-1\r\n", (10, 100)).await.unwrap().unwrap(),
        [Node::Nil],
    );
    same(
        reply_of(b"*0\r\n", (10, 100)).await.unwrap().unwrap(),
        [Node::Array(0)],
    );
    // Over the node cap at the array's header, over the byte cap at
    // the bulk's.
    assert!(matches!(
        reply_of(b"*1000000\r\n", (10, 100)).await,
        Err(ReadError::TooLarge)
    ));
    assert!(matches!(
        reply_of(b"$1000000\r\n", (10, 100)).await,
        Err(ReadError::TooLarge)
    ));
    // Too deep.
    let deep = "*1\r\n".repeat(MAX_DEPTH + 1) + ":1\r\n";
    assert!(matches!(
        reply_of(deep.as_bytes(), (1000, 100)).await,
        Err(ReadError::TooLarge)
    ));
    // RESP3, a broken bulk, a cut reply.
    assert!(matches!(
        reply_of(b"%1\r\n", (10, 100)).await,
        Err(ReadError::Protocol)
    ));
    assert!(matches!(
        reply_of(b"$1\r\nab\r\n", (10, 100)).await,
        Err(ReadError::Protocol)
    ));
    assert!(matches!(
        reply_of(b"*2\r\n:1\r\n", (10, 100)).await,
        Err(ReadError::Broken)
    ));
    // A whole reply that is an error is a node of the answer; text
    // is charged as kept, a byte that is not UTF-8 as three.
    assert!(matches!(
        reply_of(b"-ERR x\r\n", (0, 100)).await,
        Err(ReadError::TooLarge)
    ));
    assert!(matches!(
        reply_of(b"+\xff\xff\r\n", (10, 4)).await,
        Err(ReadError::TooLarge)
    ));
    // A line with no end, longer than any.
    let long = vec![b'+'; MAX_LINE + 10];
    assert!(matches!(
        reply_of(&long, (10, u64::MAX)).await,
        Err(ReadError::TooLarge)
    ));
}
