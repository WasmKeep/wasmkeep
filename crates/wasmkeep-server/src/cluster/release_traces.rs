//! A release (`tenure::Releases`) against a copy of what it was, as `tenure_traces.rs` does
//! it: both on one script of answers, on one hold.
#![allow(clippy::unwrap_used)] // test code

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use wasmkeep_cluster::hold_cell;
use wasmkeep_cluster::node_lease::{Hold, ReadBack as Read, ReleaseAnswer, Released};
use wasmkeep_cluster::tenure::{Landed, LeaseReturn, NodeValidity, ReadBack, Releases, Releasing};

use super::anchor_traces::{Fate, Scripted, fates, view_on};
use super::tenure_traces::{Held, Numbers, held};
use super::*;

const RELEASE_TRIES: Duration = Duration::from_secs(1);

/// What a release asks of its node, and tells it, written down as the server does each.
struct Node<'a> {
    clock: Held,
    owners: Owners<&'a Scripted, Held>,
    validity: Arc<NodeValidity<Held, RuntimeTimer>>,
    taken: AtomicBool,
    gate_takes: u64,
    log: Mutex<Vec<(u64, String)>>,
}

impl Node<'_> {
    fn say(&self, what: impl Into<String>) {
        let at = self.clock.now_ms();
        self.log.lock().unwrap().push((at, what.into()));
    }

    async fn gate_for_release(&self, hold: &Hold) {
        self.say(format!("gate {}", hold.key));
        tokio::time::sleep(Duration::from_millis(self.gate_takes)).await;
    }

    fn identity_taken(&self) -> bool {
        self.taken.load(Ordering::SeqCst)
    }

    fn release_attempt(&self) -> Duration {
        Duration::from_millis(400)
    }
}

/// `Cluster` as it was.
impl Node<'_> {
    async fn release_now(&self, hold: &Hold) -> ReleaseAnswer {
        let since = hold.head.by_record.since;
        let stands = || since.is_none_or(|epoch| self.validity.valid_in(epoch));
        self.owners.release_answer_if(hold, stands).await
    }

    fn released_after_lapse(&self, key: &str) {
        self.say(format!("after the lapse {key}"));
    }

    fn release_landed(&self, hold: &Hold, written: Option<Version>) {
        self.say(format!("landed {} {written:?} false", hold.key));
    }

    fn superseded_release(&self, hold: &Hold, read: Option<Read>) -> ReadBack {
        match read {
            Some(Read::ReleasedAt(version)) => {
                self.say(format!("landed {} {:?} true", hold.key, Some(version)));
                ReadBack::Landed
            }
            Some(Read::Other) => {
                self.say(format!("superseded {}", hold.key));
                ReadBack::Superseded
            }
            Some(Read::Unreadable) | None => ReadBack::Unread,
        }
    }

    fn push(&self, hold: &Hold) {
        self.say(format!("pending {hold:?}"));
    }

    async fn send_release(&self, hold: &Hold) -> Released {
        self.gate_for_release(hold).await;
        if self.identity_taken() {
            return Released::Pending;
        }
        let invalid = !self.validity.valid();
        let answer = tokio::time::timeout(self.release_attempt(), self.release_now(hold))
            .await
            .unwrap_or(ReleaseAnswer::PENDING);
        let (sent, written) = (answer.released, answer.written);
        if invalid && sent == Released::Released {
            self.released_after_lapse(&hold.key);
        }
        if sent == Released::Released {
            self.release_landed(hold, written);
        }
        if sent == Released::Superseded {
            return match self.superseded_release(hold, answer.read_back) {
                ReadBack::Landed => {
                    if invalid {
                        self.released_after_lapse(&hold.key);
                    }
                    Released::Released
                }
                ReadBack::Superseded => Released::Superseded,
                ReadBack::Unread => Released::Pending,
            };
        }
        sent
    }

    async fn release_or_keep(&self, hold: Hold) -> LeaseReturn {
        match self.send_release(&hold).await {
            Released::Released => LeaseReturn::Released,
            Released::Superseded => LeaseReturn::Superseded,
            Released::Pending | Released::Unchanged => {
                self.push(&hold);
                LeaseReturn::Pending
            }
        }
    }

    /// `LeaseHold::release`, from the gate on.
    async fn release(&self, hold: Hold) -> LeaseReturn {
        self.gate_for_release(&hold).await;
        let deadline = tokio::time::Instant::now() + RELEASE_TRIES;
        loop {
            if self.identity_taken() {
                self.push(&hold);
                return LeaseReturn::Pending;
            }
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            let bound = self
                .release_attempt()
                .min(left.max(Duration::from_millis(50)));
            let invalid = !self.validity.valid();
            let answer = tokio::time::timeout(bound, self.release_now(&hold))
                .await
                .unwrap_or(ReleaseAnswer::PENDING);
            let (sent, written) = (answer.released, answer.written);
            if invalid && sent == Released::Released {
                self.released_after_lapse(&hold.key);
            }
            match sent {
                Released::Released => {
                    self.release_landed(&hold, written);
                    return LeaseReturn::Released;
                }
                Released::Superseded => match self.superseded_release(&hold, answer.read_back) {
                    ReadBack::Landed => {
                        if invalid {
                            self.released_after_lapse(&hold.key);
                        }
                        return LeaseReturn::Released;
                    }
                    ReadBack::Superseded => return LeaseReturn::Superseded,
                    ReadBack::Unread => {
                        self.push(&hold);
                        return LeaseReturn::Pending;
                    }
                },
                Released::Pending | Released::Unchanged
                    if tokio::time::Instant::now() >= deadline =>
                {
                    self.say("gave up");
                    self.push(&hold);
                    return LeaseReturn::Pending;
                }
                Released::Pending | Released::Unchanged => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            }
        }
    }
}

/// In the order that `Cluster` has.
impl Releasing for Node<'_> {
    fn identity_taken(&self) -> bool {
        self.identity_taken()
    }

    fn attempt(&self) -> Duration {
        self.release_attempt()
    }

    async fn gate(&self, hold: &Hold) {
        self.gate_for_release(hold).await;
    }

    fn landed(&self, hold: &Hold, landed: Landed) {
        if landed.after_lapse && !landed.read_back {
            self.released_after_lapse(&hold.key);
        }
        let (version, read_back) = (landed.version, landed.read_back);
        self.say(format!("landed {} {version:?} {read_back}", hold.key));
        if landed.after_lapse && read_back {
            self.released_after_lapse(&hold.key);
        }
    }

    fn superseded(&self, hold: &Hold) {
        self.say(format!("superseded {}", hold.key));
    }

    fn pending(&self, hold: Hold, gave_up: bool) {
        if gave_up {
            self.say("gave up");
        }
        self.push(&hold);
    }
}

#[derive(Debug, Clone, Copy)]
struct Script {
    /// Of the hold: as [`view_on`] has it, whether it ran the actor, and whether its app
    /// goes by its records.
    earlier: u64,
    activated: bool,
    by_record: bool,
    /// The hold just before it had put its stamp on what this one restored.
    stamped: bool,
    /// It is tried until it is known, or sent once.
    tried: bool,
    gate_takes: u64,
    /// The node's lease ends then, and is valid again later.
    lapses: u64,
    back: u64,
    /// Another writer replaces it.
    taken_at: u64,
    cut_at: u64,
}

type Told = Vec<(u64, String)>;

async fn run(clock: Held, script: Script, fates: &[(u64, Fate)], old: bool) -> [Told; 3] {
    let store = Scripted::new(clock, fates);
    let owners = Owners::new(
        &store,
        clock,
        "n",
        "i",
        "nodes/",
        LeaseConfig::default_safe(),
    );
    let validity = Arc::new(NodeValidity::with(clock, RuntimeTimer));
    let _ = validity.publish(Some(clock.now().plus(1_000_000)));
    let view = view_on(&owners, &validity, script.earlier);
    if script.activated {
        view.activated();
    }
    let _ = validity.publish(Some(clock.now().plus(script.lapses)));
    let mut hold = hold_cell::end(&view.cell).unwrap();
    if !script.by_record {
        hold.head.by_record.since = None;
    }
    if script.stamped
        && let Some(found) = &mut hold.head.inherited
    {
        found.set_at = hold.generation - 1;
    }
    let node = Node {
        clock,
        owners,
        validity: Arc::clone(&validity),
        taken: AtomicBool::new(false),
        gate_takes: script.gate_takes,
        log: Mutex::default(),
    };
    let meanwhile = async {
        let after = |ms| tokio::time::sleep(Duration::from_millis(ms));
        let back = async {
            after(script.lapses + script.back).await;
            let _ = validity.publish(Some(clock.now().plus(1_000_000)));
        };
        let taken = async {
            after(script.taken_at).await;
            node.taken.store(true, Ordering::SeqCst);
        };
        tokio::join!(back, taken);
        std::future::pending::<()>().await;
    };
    let releasing = async {
        let releases = Releases::new(&node, &node.owners, &*node.validity);
        match (old, script.tried) {
            (true, true) => node.release(hold).await,
            (true, false) => node.release_or_keep(hold).await,
            (false, true) => releases.tried(hold).await,
            (false, false) => releases.once_or_keep(hold).await,
        }
    };
    let end = tokio::select! {
        biased;
        () = tokio::time::sleep(Duration::from_millis(script.cut_at)) => "cut".into(),
        () = meanwhile => unreachable!(),
        end = releasing => format!("{end:?}"),
    };
    let record = format!("{end}: {}", store.record());
    let told = node.log.lock().unwrap().clone();
    [store.log(), told, vec![(clock.now_ms(), record)]]
}

/// A release whose requests are answered late, not at all or after a rival's, on a node whose
/// lease ends, comes back or is replaced, given up at any moment: the same requests at the
/// same times, the same told to the node, and the same end and record.
#[test]
fn a_release_goes_as_it_did() {
    let mut seen = BTreeMap::<&str, u64>::new();
    for seed in 1..=8_000 {
        let n = Numbers(AtomicU64::new(seed * 0x9e37_79b9));
        n.below(2);
        let rare = |within: u64| {
            if n.below(4) == 0 {
                n.below(within)
            } else {
                1 << 30
            }
        };
        let script = Script {
            earlier: n.below(12),
            activated: n.below(2) == 0,
            by_record: n.below(4) > 0,
            stamped: n.below(2) == 0,
            tried: n.below(3) > 0,
            gate_takes: if n.below(3) == 0 { n.below(120) } else { 0 },
            lapses: if n.below(2) == 0 {
                n.below(400)
            } else {
                1 << 30
            },
            back: n.below(600),
            taken_at: rare(300),
            cut_at: rare(1_000),
        };
        // Now and then a bucket that is slow, or one that loses most.
        let fates = fates(&n, 24, if n.below(3) == 0 { 700 } else { 90 });
        let old = held(async |clock| run(clock, script, &fates, true).await);
        let new = held(async |clock| run(clock, script, &fates, false).await);
        assert_eq!(old, new, "seed {seed}: {script:?} {fates:?}");
        let [requests, told, end] = &new;
        let said = |what: &str| told.iter().any(|(_, told)| told.starts_with(what));
        let landed = |how: &str| {
            told.iter()
                .any(|(_, t)| t.starts_with("landed") && t.ends_with(how))
        };
        let puts = requests
            .iter()
            .filter(|(_, r)| r.starts_with("PUT"))
            .count();
        let ended = |how: &str| end[0].1.starts_with(how);
        for (what, so) in [
            ("landed", landed("false")),
            ("read back", landed("true")),
            (
                "after the lapse",
                said("after the lapse") && landed("false"),
            ),
            (
                "read back after it",
                said("after the lapse") && landed("true"),
            ),
            ("superseded", said("superseded")),
            ("gave up", said("gave up")),
            ("nothing sent", ended("Pending") && puts == 0),
            ("tried again", puts > 1 && ended("Released")),
            (
                "unread",
                ended("Pending") && said("pending") && !said("gave up") && puts > 0,
            ),
            ("cut", ended("cut")),
        ] {
            *seen.entry(what).or_default() += u64::from(so);
        }
    }
    println!("{seen:#?}");
    assert!(seen.values().all(|n| *n >= 10), "{seen:?}");
}
