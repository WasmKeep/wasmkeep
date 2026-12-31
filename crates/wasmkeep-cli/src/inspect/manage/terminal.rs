use std::{
    io::Write,
    sync::{Arc, Mutex},
};

#[async_trait::async_trait]
pub(in crate::inspect) trait Prompt: Send + Sync {
    async fn read(&self, words: &str, name: &str) -> Option<String>;
}

#[derive(Default)]
pub(in crate::inspect) struct Terminal(Arc<Mutex<()>>);

#[async_trait::async_trait]
impl Prompt for Terminal {
    async fn read(&self, words: &str, name: &str) -> Option<String> {
        let lock = self.0.clone();
        let message = format!(
            "\n{words}\nThe page shows the outcome. Type {name} within 60 seconds to confirm: "
        );
        tokio::task::spawn_blocking(move || {
            // A timed-out reader can never answer a subsequent prompt.
            let _reader = lock.try_lock().ok()?;
            let stdin = std::io::stdin();
            #[cfg(unix)]
            rustix::termios::tcflush(&stdin, rustix::termios::QueueSelector::IFlush).ok()?;
            let mut output = std::io::stderr();
            output.write_all(message.as_bytes()).ok()?;
            output.flush().ok()?;
            read_line(stdin)
        })
        .await
        .ok()
        .flatten()
    }
}

#[cfg(unix)]
fn read_line(stdin: std::io::Stdin) -> Option<String> {
    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    let mut fds = [PollFd::new(&stdin, PollFlags::IN)];
    let limit = Timespec::try_from(super::MINUTE).ok()?;
    if poll(&mut fds, Some(&limit)).ok()? == 0 {
        return None;
    }
    // A canonical terminal returns at most one line. Reject partial input.
    let mut buf = [0; 256];
    let n = rustix::io::read(&stdin, &mut buf).ok()?;
    String::from_utf8(buf[..n].to_vec()).ok()
}

#[cfg(not(unix))]
fn read_line(stdin: std::io::Stdin) -> Option<String> {
    let mut line = String::new();
    stdin.read_line(&mut line).ok()?;
    Some(line)
}
