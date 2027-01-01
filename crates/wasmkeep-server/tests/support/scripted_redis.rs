//! A Redis server that records what it was asked.
#![allow(dead_code)] // Not every suite changes the script.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

/// One command from a client, as RESP2 bulk strings; `None` at the end.
async fn command(r: &mut BufReader<TcpStream>) -> Option<Vec<String>> {
    let mut line = String::new();
    if r.read_line(&mut line).await.ok()? == 0 {
        return None;
    }
    let n: usize = line.trim_end().strip_prefix('*')?.parse().ok()?;
    let mut out = Vec::new();
    for _ in 0..n {
        line.clear();
        r.read_line(&mut line).await.ok()?;
        let len: usize = line.trim_end().strip_prefix('$')?.parse().ok()?;
        let mut body = vec![0u8; len + 2];
        r.read_exact(&mut body).await.ok()?;
        out.push(String::from_utf8_lossy(&body[..len]).into_owned());
    }
    Some(out)
}

type Script = Arc<dyn Fn(&[String]) -> String + Send + Sync>;

/// A scripted server on 127.0.0.1: what it answers each command (its
/// script can be replaced), how many connections it accepted, and every
/// command it was sent.
pub(crate) struct Scripted {
    pub(crate) addr: SocketAddr,
    accepted: Arc<AtomicUsize>,
    script: Arc<Mutex<Script>>,
    pub(crate) seen: Arc<Mutex<Vec<Vec<String>>>>,
}

impl Scripted {
    pub(crate) fn set(&self, script: impl Fn(&[String]) -> String + Send + Sync + 'static) {
        *self.script.lock().unwrap() = Arc::new(script);
    }

    pub(crate) fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }

    pub(crate) fn saw(&self, word: &str) -> bool {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.iter().any(|w| w.eq_ignore_ascii_case(word)))
    }
}

pub(crate) async fn scripted(
    script: impl Fn(&[String]) -> String + Send + Sync + 'static,
) -> Scripted {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let script: Arc<Mutex<Script>> = Arc::new(Mutex::new(Arc::new(script)));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (count, s, log) = (
        Arc::clone(&accepted),
        Arc::clone(&script),
        Arc::clone(&seen),
    );
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            count.fetch_add(1, Ordering::SeqCst);
            let (s, log) = (Arc::clone(&s), Arc::clone(&log));
            tokio::spawn(async move {
                let mut r = BufReader::new(stream);
                while let Some(cmd) = command(&mut r).await {
                    log.lock().unwrap().push(cmd.clone());
                    let answer = Arc::clone(&*s.lock().unwrap());
                    let out = answer(&cmd);
                    if r.get_mut().write_all(out.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    Scripted {
        addr,
        accepted,
        script,
        seen,
    }
}
