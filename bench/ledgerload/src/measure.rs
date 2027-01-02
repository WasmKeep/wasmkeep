//! One persistent HTTP/1 connection per client. No pipelining or retries.
//! Keep the response bytes until the clock stops. Python audits the whole run.
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use clap::Args;
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::client::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

#[derive(Args)]
pub(super) struct Options {
    /// Omit for a loopback server that answers without storing anything.
    #[arg(long)]
    port: Option<u16>,
    #[arg(long)]
    clients: usize,
    #[arg(long)]
    actors: usize,
    /// How long to write. A client starts no write after it. Omit to probe
    /// each actor once.
    #[arg(long)]
    seconds: Option<f64>,
    /// Call the Rivet gateway using RIVET_TOKEN from the environment.
    #[arg(long)]
    rivet: bool,
    /// Invoke the Virtual Object through Restate ingress.
    #[arg(long, requires = "seconds", conflicts_with = "rivet")]
    restate: bool,
}

async fn empty_server(body: &'static str) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            stream.set_nodelay(true).unwrap();
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| async move {
                    req.into_body().collect().await.unwrap();
                    Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(
                        body.as_bytes(),
                    ))))
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    port
}

fn request(
    host: &str,
    actor: &str,
    id: &str,
    write: bool,
    token: Option<&str>,
    restate: bool,
) -> Request<Full<Bytes>> {
    let builder = Request::builder().header("host", host);
    if restate {
        return builder
            .method("POST")
            .uri(format!("/ledger/{actor}/increment"))
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(format!(r#""{id}""#))))
            .unwrap();
    }
    if let Some(token) = token {
        let (action, args) = if write {
            ("increment", format!(r#"{{"args":["{id}"]}}"#))
        } else {
            ("read", r#"{"args":[true]}"#.to_owned())
        };
        return builder.method("POST")
            .uri(format!("/gateway/ledger/action/{action}?rvt-namespace=default&rvt-method=get&rvt-key={actor}"))
            .header("x-rivet-token", token)
            .header("x-rivet-encoding", "json")
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(args))).unwrap();
    }
    let (method, path) = if write {
        ("POST", format!("/actor/ledger/{actor}/op?id={id}"))
    } else {
        ("GET", format!("/actor/ledger/{actor}/probe"))
    };
    builder
        .method(method)
        .uri(path)
        .body(Full::default())
        .unwrap()
}

pub(super) async fn run(opts: Options) {
    let write = opts.seconds.is_some();
    let limit = opts.seconds.map(Duration::from_secs_f64);
    let count = if write { usize::MAX } else { opts.actors };
    assert!(opts.actors > 0 && opts.clients > 0 && count >= opts.clients);
    let port = match opts.port {
        Some(port) => port,
        None => {
            empty_server(match (write, opts.rivet) {
                (true, false) => "1",
                (false, false) => "cold\n1 a0\n",
                (true, true) => r#"{"output":1}"#,
                (false, true) => r#"{"output":"cold\n1 a0\n"}"#,
            })
            .await
        }
    };
    let host = format!("127.0.0.1:{port}");
    let token = opts.rivet.then(|| std::env::var("RIVET_TOKEN").unwrap());
    let mut connections = Vec::new();
    for _ in 0..opts.clients {
        let socket = TcpStream::connect(&host).await.unwrap();
        socket.set_nodelay(true).unwrap();
        let (sender, connection) = http1::handshake(TokioIo::new(socket)).await.unwrap();
        tokio::spawn(connection);
        connections.push(sender);
    }
    let next = Arc::new(AtomicUsize::new(opts.clients));
    let mut clients = JoinSet::new();
    let start = Instant::now();
    for (first, mut sender) in connections.into_iter().enumerate() {
        let next = next.clone();
        let host = host.clone();
        let token = token.clone();
        clients.spawn(async move {
            let mut answers = Vec::new();
            let mut i = first;
            while i < count {
                let actor = format!("a{}", i % opts.actors);
                let id = if write {
                    format!("w{i}")
                } else {
                    actor.clone()
                };
                let req = request(&host, &actor, &id, write, token.as_deref(), opts.restate);
                let sent = Instant::now();
                let body = tokio::time::timeout(Duration::from_secs(30), async {
                    let response = sender.send_request(req).await.unwrap();
                    assert_eq!(response.status(), 200);
                    response.into_body().collect().await.unwrap().to_bytes()
                })
                .await
                .unwrap();
                let done = Instant::now();
                answers.push((actor, id, done.duration_since(sent).as_nanos(), body));
                // Before the next number is taken: those that were written have no gap.
                if limit.is_some_and(|limit| done.duration_since(start) >= limit) {
                    break;
                }
                i = next.fetch_add(1, Ordering::Relaxed);
            }
            (Instant::now(), answers)
        });
    }
    let mut end = start;
    let mut results = Vec::new();
    while let Some(client) = clients.join_next().await {
        let (done, answers) = client.unwrap();
        end = end.max(done);
        results.push(answers);
    }
    println!("{}", end.duration_since(start).as_nanos());
    for (actor, id, ns, body) in results.into_iter().flatten() {
        let value = std::str::from_utf8(&body).unwrap();
        println!(
            "{}",
            serde_json::to_string(&(actor, id, ns, value)).unwrap()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::Mutex;

    #[tokio::test]
    async fn each_connection_serves_multiple_requests_without_repeating_an_id() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(HashSet::new()));
        let requests = seen.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            drop(listener);
            let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                assert_eq!(req.method(), "POST");
                assert!(requests.lock().unwrap().insert(req.uri().to_string()));
                async { Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"1")))) }
            });
            hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await
                .unwrap();
        });
        run(Options {
            port: Some(port),
            clients: 1,
            actors: 2,
            seconds: Some(0.05),
            rivet: false,
            restate: false,
        })
        .await;
        server.await.unwrap();
        let seen = seen.lock().unwrap();
        assert!(seen.len() > 1, "{seen:?}");
        let expected = (0..seen.len())
            .map(|i| format!("/actor/ledger/a{}/op?id=w{i}", i % 2))
            .collect::<HashSet<_>>();
        assert_eq!(*seen, expected);
    }
}
