use super::*;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, Sender};

const LIMIT: Duration = Duration::from_secs(2);

fn gap(n: u64) -> String {
    format!("WARN {n}\n")
}

#[test]
fn the_count_follows_the_last_line_kept_even_at_the_end() {
    let queue = Queue::new(size_of::<Line>() * 2 + 6);
    queue.push(b"a\n");
    queue.push(b"too big for the queue even on its own, so omit it in full\n");
    queue.push(b"bbb\n");
    queue.push(b"c\n");
    queue.push(b"d\n");
    let mut out = Vec::new();
    queue.close();
    queue.run(&mut out, gap);
    assert_eq!(out, b"a\nWARN 1\nbbb\nWARN 2\n");
}

struct Stalled {
    started: Sender<()>,
    resume: Receiver<()>,
    bytes: Vec<u8>,
}

impl Write for Stalled {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.bytes.is_empty() {
            self.started.send(()).unwrap();
            self.resume.recv_timeout(LIMIT).unwrap();
        }
        self.bytes.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_stalled_write_delays_the_end_but_never_the_producer() {
    let queue = Arc::new(Queue::new(size_of::<Line>() + 4));
    let (started, writing) = mpsc::channel();
    let (go, resume) = mpsc::channel();
    let (sent, received) = mpsc::channel();
    let worker = queue.clone();
    let handle = std::thread::spawn(move || {
        let mut sink = Stalled {
            started,
            resume,
            bytes: Vec::new(),
        };
        worker.run(&mut sink, gap);
        sink.bytes
    });
    queue.push(b"one\n");
    writing.recv_timeout(LIMIT).unwrap();
    let producer = queue.clone();
    std::thread::spawn(move || {
        producer.push(b"two\n");
        producer.push(b"lost\n");
        sent.send(()).unwrap();
    });
    received.recv_timeout(Duration::from_secs(1)).unwrap();
    let start = Instant::now();
    assert!(!queue.finish(Duration::from_millis(50)));
    assert!(start.elapsed() >= Duration::from_millis(50));
    assert!(start.elapsed() < Duration::from_secs(1));
    go.send(()).unwrap();
    assert!(queue.finish(LIMIT));
    assert_eq!(handle.join().unwrap(), b"one\ntwo\nWARN 1\n");
}

#[test]
fn a_write_error_does_not_stop_the_next_line_or_report_itself() {
    #[derive(Default)]
    struct FailsOnce {
        calls: usize,
        bytes: Vec<u8>,
    }
    impl Write for FailsOnce {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.calls += 1;
            if self.calls == 1 {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            self.bytes.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let queue = Queue::new(BYTES);
    queue.push(b"lost\n");
    queue.push(b"next\n");
    queue.close();
    let mut sink = FailsOnce::default();
    queue.run(&mut sink, gap);
    assert_eq!(sink.bytes, b"next\n");
    assert_eq!(sink.calls, 2);
}

#[test]
fn a_partial_write_then_an_error_does_not_join_two_lines() {
    #[derive(Default)]
    struct Short {
        bytes: Vec<u8>,
        failed: bool,
    }
    impl Write for Short {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.bytes.is_empty() {
                return self.bytes.write(&bytes[..2]);
            }
            if !self.failed {
                self.failed = true;
                return Err(io::ErrorKind::StorageFull.into());
            }
            self.bytes.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let queue = Queue::new(BYTES);
    queue.push(b"first\n");
    queue.push(b"second\n");
    queue.close();
    let mut sink = Short::default();
    queue.run(&mut sink, gap);
    assert_eq!(sink.bytes, b"fi\nsecond\n");
}

#[test]
fn unwinding_drains_the_lines_before_the_panic() {
    let queue = Queue::new(BYTES);
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let mut bytes = Vec::new();
            queue.run(&mut bytes, gap);
            bytes
        });
        let panic = std::panic::catch_unwind(|| {
            let _guard = Guard { queue: &queue };
            queue.push(b"first\n");
            queue.push(b"second\n");
            panic!("unwind through the guard");
        });
        assert!(panic.is_err());
        assert!(queue.lock().done);
        assert_eq!(worker.join().unwrap(), b"first\nsecond\n");
    });
}
