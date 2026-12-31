//! Only the writer thread touches stderr. Never hold the queue across a write.
use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::{Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use wasmkeep_server::metrics::log_line_dropped;

// Room for thousands of ordinary events or about 128 journal-sized events.
const BYTES: usize = 4 * 1024 * 1024;
// Even a node stopping because it lost its lease can have a stuck log.
const STOP: Duration = Duration::from_secs(1);

static LOG: OnceLock<Queue> = OnceLock::new();

#[derive(Debug)]
struct Line {
    before: u64,
    bytes: Box<[u8]>,
}

#[derive(Debug, Default)]
struct State {
    lines: VecDeque<Line>,
    used: usize,
    // No slot is needed to report a full queue, even if it stays quiet.
    missing: u64,
    closing: bool,
    done: bool,
}

#[derive(Debug)]
pub struct Queue {
    limit: usize,
    state: Mutex<State>,
    changed: Condvar,
}

impl Queue {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            state: Mutex::default(),
            changed: Condvar::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn push(&self, bytes: &[u8]) {
        let mut state = self.lock();
        let cost = size_of::<Line>() + bytes.len();
        let dropped = state.closing || cost > self.limit - state.used;
        if !dropped {
            let before = std::mem::take(&mut state.missing);
            state.lines.push_back(Line {
                before,
                bytes: bytes.into(),
            });
            state.used += cost;
        } else if !state.closing {
            state.missing += 1;
        }
        drop(state);
        self.changed.notify_one();
        if dropped {
            log_line_dropped();
        }
    }

    fn next(&self) -> Option<Line> {
        let mut state = self
            .changed
            .wait_while(self.lock(), |s| {
                s.lines.is_empty() && s.missing == 0 && !s.closing
            })
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(line) = state.lines.pop_front() {
            state.used -= size_of::<Line>() + line.bytes.len();
            return Some(line);
        }
        (state.missing != 0).then(|| Line {
            before: std::mem::take(&mut state.missing),
            bytes: Box::default(),
        })
    }

    fn run(&self, out: &mut impl Write, gap: impl Fn(u64) -> String) {
        let mut partial = false;
        while let Some(line) = self.next() {
            if line.before != 0 {
                // Never feed a failed warning back into the queue.
                let _ = write_line(out, gap(line.before).as_bytes(), &mut partial);
            }
            if !line.bytes.is_empty() && write_line(out, &line.bytes, &mut partial).is_err() {
                log_line_dropped();
            }
        }
        let _ = out.flush();
        self.lock().done = true;
        self.changed.notify_all();
    }

    fn close(&self) {
        self.lock().closing = true;
        self.changed.notify_all();
    }

    /// Wait for the last write, including one already out of the queue.
    pub fn drain(&self) {
        self.finish(STOP);
    }

    fn finish(&self, timeout: Duration) -> bool {
        let start = Instant::now();
        self.close();
        let (state, _) = self
            .changed
            .wait_timeout_while(self.lock(), timeout.saturating_sub(start.elapsed()), |s| {
                !s.done
            })
            .unwrap_or_else(PoisonError::into_inner);
        state.done
    }
}

// A disk can fill after accepting a prefix. Separate it from the next
// event once the disk takes writes again.
fn write_line(out: &mut impl Write, mut bytes: &[u8], partial: &mut bool) -> io::Result<()> {
    if *partial {
        out.write_all(b"\n")?;
        *partial = false;
    }
    while !bytes.is_empty() {
        match out.write(bytes) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => {
                bytes = &bytes[n..];
                *partial = !bytes.is_empty();
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

// tracing-subscriber formats one complete event before calling write_all.
impl Write for &Queue {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.push(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Held by main through the last diagnostic, including during unwinding.
#[derive(Debug)]
pub struct Guard<'a> {
    pub queue: &'a Queue,
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.queue.drain();
    }
}

pub fn start(gap: impl Fn(u64) -> String + Send + 'static) -> io::Result<Guard<'static>> {
    LOG.set(Queue::new(BYTES))
        .map_err(|_| io::Error::other("the log writer is already running"))?;
    let queue = LOG.wait();
    std::thread::Builder::new()
        .name("wasmkeep-log".into())
        .spawn(move || queue.run(&mut io::stderr(), gap))?;
    Ok(Guard { queue })
}

/// Explicit exits skip main's guard. One-off commands have no queue.
pub fn exit(code: i32) -> ! {
    if let Some(queue) = LOG.get() {
        queue.drain();
    }
    std::process::exit(code)
}

#[cfg(test)]
mod tests;
