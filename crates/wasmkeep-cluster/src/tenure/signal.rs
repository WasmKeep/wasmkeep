use std::sync::{Arc, Mutex, MutexGuard};

use event_listener::Event;

/// A value, and word of each change of it to whoever waits for one: what a watch channel of a
/// runtime is, for code that knows none.
pub struct Signal<T>(Arc<Shared<T>>);

struct Shared<T> {
    state: Mutex<State<T>>,
    changed: Event,
}

struct State<T> {
    value: T,
    /// Moves with every change.
    version: u64,
    /// The [`Signal`] is gone: no change comes any more.
    closed: bool,
}

/// One that waits for the changes of a [`Signal`].
pub struct Changes<T> {
    shared: Arc<Shared<T>>,
    seen: u64,
}

/// The [`Signal`] is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Closed;

impl<T> Shared<T> {
    fn state(&self) -> MutexGuard<'_, State<T>> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn tell(&self) {
        self.changed.notify(usize::MAX);
    }
}

impl<T: Copy> Signal<T> {
    pub fn new(value: T) -> Self {
        Self(Arc::new(Shared {
            state: Mutex::new(State {
                value,
                version: 0,
                closed: false,
            }),
            changed: Event::new(),
        }))
    }

    pub fn get(&self) -> T {
        self.0.state().value
    }

    /// Changes the value, and wakes whoever waits even if it is as it was.
    pub fn modify(&self, change: impl FnOnce(&mut T)) {
        {
            let mut state = self.0.state();
            change(&mut state.value);
            state.version = state.version.wrapping_add(1);
        }
        self.0.tell();
    }

    /// The changes from now on.
    pub fn subscribe(&self) -> Changes<T> {
        Changes {
            seen: self.0.state().version,
            shared: Arc::clone(&self.0),
        }
    }
}

impl<T> Drop for Signal<T> {
    fn drop(&mut self) {
        self.0.state().closed = true;
        self.0.tell();
    }
}

impl<T: Copy> Changes<T> {
    /// The value now, marked seen: a change after this ends the next [`Self::changed`] at once.
    pub fn look(&mut self) -> T {
        let state = self.shared.state();
        self.seen = state.version;
        state.value
    }

    /// Waits for a change that was not seen, and marks it seen. Dropped before that, it has
    /// seen nothing.
    ///
    /// # Errors
    /// None is left and none can come.
    pub async fn changed(&mut self) -> Result<(), Closed> {
        while !self.unseen()? {
            // Listening before the look: a change in between ends the wait.
            let told = self.shared.changed.listen();
            if self.unseen()? {
                break;
            }
            told.await;
        }
        Ok(())
    }

    fn unseen(&mut self) -> Result<bool, Closed> {
        let state = self.shared.state();
        let unseen = state.version != self.seen;
        self.seen = state.version;
        if !unseen && state.closed {
            return Err(Closed);
        }
        Ok(unseen)
    }
}

impl<T: Copy + std::fmt::Debug> std::fmt::Debug for Signal<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Signal").field(&self.get()).finish()
    }
}

impl<T> std::fmt::Debug for Changes<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Changes")
            .field("seen", &self.seen)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // test code
mod tests {
    use super::*;
    use std::task::{Context, Poll, Waker};

    fn poll<F: Future>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    /// A change is told once to each, those between two looks as one, and none that was seen.
    #[test]
    fn a_change_that_was_not_seen_is_told_once() {
        let signal = Signal::new(1);
        let mut changes = signal.subscribe();
        signal.modify(|v| *v = 2);
        signal.modify(|v| *v = 3);
        assert_eq!(poll(std::pin::pin!(changes.changed())), Poll::Ready(Ok(())));
        assert!(poll(std::pin::pin!(changes.changed())).is_pending());
        signal.modify(|v| *v = 4);
        assert_eq!(changes.look(), 4);
        assert!(poll(std::pin::pin!(changes.changed())).is_pending());
        signal.modify(|_| ());
        drop(signal);
        assert_eq!(poll(std::pin::pin!(changes.changed())), Poll::Ready(Ok(())));
        assert_eq!(
            poll(std::pin::pin!(changes.changed())),
            Poll::Ready(Err(Closed))
        );
        assert_eq!(changes.look(), 4);
    }

    /// One that waits already is woken, by a change and by the end; a wait given up takes
    /// nothing with it.
    #[tokio::test]
    async fn whoever_waits_is_woken() {
        let signal = Arc::new(Signal::new(0));
        let waits = |mut changes: Changes<i32>| {
            tokio::spawn(async move {
                let first = changes.changed().await;
                (first, changes.changed().await)
            })
        };
        let both = [waits(signal.subscribe()), waits(signal.subscribe())];
        let mut given_up = signal.subscribe();
        assert!(poll(std::pin::pin!(given_up.changed())).is_pending());
        tokio::task::yield_now().await;
        signal.modify(|v| *v = 1);
        tokio::task::yield_now().await;
        assert_eq!(given_up.changed().await, Ok(()));
        drop(signal);
        for told in both {
            assert_eq!(told.await.unwrap(), (Ok(()), Err(Closed)));
        }
    }

    /// From many threads at once, no change is missed for good.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_last_change_is_seen_by_all() {
        for _ in 0..200 {
            let signal = Arc::new(Signal::new(0));
            let readers: Vec<_> = (0..4)
                .map(|_| {
                    let mut changes = signal.subscribe();
                    tokio::spawn(async move {
                        while changes.look() < 20 && changes.changed().await.is_ok() {}
                    })
                })
                .collect();
            for n in 1..=20 {
                signal.modify(|v| *v = n);
                if n % 5 == 0 {
                    tokio::task::yield_now().await;
                }
            }
            for reader in readers {
                reader.await.unwrap();
            }
        }
    }
}
