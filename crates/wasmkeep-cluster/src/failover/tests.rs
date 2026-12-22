use super::*;

const HORIZON: u64 = 10_000;
const T: u64 = 1_000_000;

fn watch() -> OwnerWatch {
    // ttl 10 s, grace 5 s, skew 1 s.
    OwnerWatch::new("me", &LeaseConfig::default_safe(), HORIZON)
}

fn seen(
    id: &'static str,
    state: Option<NodeState>,
    instance: &'static str,
    at: u64,
) -> Seen<'static> {
    Seen {
        id,
        state,
        instance: Some(instance),
        written_at_ms: at,
    }
}

fn live(instance: &'static str, at: u64) -> Seen<'static> {
    seen("a", Some(NodeState::Live), instance, at)
}

#[test]
fn a_node_that_renews_is_forwarded_to() {
    let mut w = watch();
    w.observe([live("i1", T)], T + 100);
    assert_eq!(w.verdict("a", T + 100, None), Verdict::Forward);
    // Up to the horizon.
    w.observe([live("i1", T)], T + HORIZON);
    assert_eq!(w.verdict("a", T + HORIZON, None), Verdict::Forward);
}

#[test]
fn a_node_is_stale_by_a_listing_not_by_time_passing_without_one() {
    let mut w = watch();
    w.observe([live("i1", T)], T + 100);
    // This node's listings stalled: the peer stays in its view, and
    // requests go to it as they do without the wait.
    assert_eq!(w.verdict("a", T + 60_000, None), Verdict::Forward);
    assert_eq!(w.verdict("a", T + 60_000, Some(T + 200)), Verdict::Forward);
    w.connect_failed("a", T + 200);
    assert_eq!(w.verdict("a", T + 60_000, None), Verdict::Suspect);
}

#[test]
fn nodes_whose_actors_waiting_never_frees_are_forwarded_to() {
    let mut w = watch();
    w.observe(
        [
            // A format from before node leases.
            seen("old", None, "i", T - 60_000),
            // Dated ahead of this clock by more than the skew.
            seen("ahead", Some(NodeState::Live), "i", T + 1_001),
            seen("ahead-fenced", Some(NodeState::Fenced), "i", T + 1_001),
            // This node itself.
            seen("me", Some(NodeState::Live), "i", T - 60_000),
        ],
        T,
    );
    for node in ["absent", "old", "ahead", "ahead-fenced", "me"] {
        assert_eq!(w.verdict(node, T, None), Verdict::Forward, "{node}");
        assert_eq!(
            w.verdict(node, T, Some(T - 5_000)),
            Verdict::Forward,
            "{node}"
        );
    }
    // Within the skew, a date ahead is an ordinary one.
    w.observe([seen("ahead", Some(NodeState::Fenced), "i", T + 1_000)], T);
    assert_eq!(
        w.verdict("ahead", T, None),
        Verdict::Stopping {
            free_at_ms: T + 16_000,
            released: false
        }
    );
}

#[test]
fn a_node_that_stopped_writing_is_stale_once_it_left_the_horizon() {
    let mut w = watch();
    w.observe([live("i1", T)], T);
    w.observe([live("i1", T)], T + HORIZON + 1);
    assert_eq!(
        w.verdict("a", T + HORIZON + 1, None),
        Verdict::Stale {
            free_at_ms: T + 15_000
        }
    );
    // First listed already stale: the same.
    let mut w = watch();
    w.observe([live("i1", T)], T + 12_000);
    assert_eq!(
        w.verdict("a", T + 12_000, None),
        Verdict::Stale {
            free_at_ms: T + 15_000
        }
    );
}

#[test]
fn a_node_out_of_the_horizon_that_still_writes_is_alive() {
    let mut w = watch();
    w.observe([live("i1", T)], T + 11_000);
    // Late, or its clock behind this one: but it wrote.
    w.observe([live("i1", T + 3_000)], T + 14_000);
    assert_eq!(w.verdict("a", T + 14_000, None), Verdict::Forward);
    assert_eq!(
        w.verdict("a", T + 14_000, Some(T + 11_000)),
        Verdict::Forward
    );
    // And stale again once a listing shows it unchanged.
    w.observe([live("i1", T + 3_000)], T + 17_000);
    assert_eq!(
        w.verdict("a", T + 17_000, None),
        Verdict::Stale {
            free_at_ms: T + 18_000
        }
    );
}

#[test]
fn a_fenced_or_released_node_is_stopping_then_free() {
    for (state, released) in [(NodeState::Fenced, false), (NodeState::Released, true)] {
        let mut w = watch();
        w.observe([seen("a", Some(state), "i1", T)], T + 1_000);
        let stopping = Verdict::Stopping {
            free_at_ms: T + 15_000,
            released,
        };
        assert_eq!(w.verdict("a", T + 1_000, None), stopping);
        // As `frees`: not at the instant itself.
        assert_eq!(w.verdict("a", T + 15_000, None), stopping);
        assert_eq!(w.verdict("a", T + 15_001, None), Verdict::Free);
    }
}

#[test]
fn a_failed_connect_makes_a_live_node_suspect() {
    let mut w = watch();
    w.observe([live("i1", T)], T + 100);
    w.connect_failed("a", T + 200);
    assert_eq!(w.verdict("a", T + 200, None), Verdict::Suspect);
    // Unchanged listings keep it, until the node leaves the horizon.
    w.observe([live("i1", T)], T + 3_000);
    assert_eq!(w.verdict("a", T + 3_000, None), Verdict::Suspect);
    w.observe([live("i1", T)], T + HORIZON + 1);
    assert_eq!(
        w.verdict("a", T + HORIZON + 1, None),
        Verdict::Stale {
            free_at_ms: T + 15_000
        }
    );
}

#[test]
fn a_failed_connect_marks_only_a_listed_live_process() {
    let mut w = watch();
    w.connect_failed("a", T);
    assert_eq!(w.verdict("a", T, None), Verdict::Forward, "never listed");
    w.observe([seen("a", None, "i1", T)], T);
    w.connect_failed("a", T);
    assert_eq!(w.verdict("a", T, None), Verdict::Forward, "an old format");
    // Another process of the node since: the mark was the older one's.
    w.observe([live("i1", T)], T);
    w.connect_failed("a", T + 100);
    w.observe([live("i2", T + 200)], T + 300);
    assert_eq!(w.verdict("a", T + 300, None), Verdict::Forward);
}

#[test]
fn a_write_listed_after_the_failure_but_made_before_it_does_not_clear_the_mark() {
    let mut w = watch();
    w.observe([live("i1", T)], T);
    // The node wrote at T + 2 900, this node last listed before that,
    // and the node died: the connect fails at T + 3 000.
    w.connect_failed("a", T + 3_000);
    w.observe([live("i1", T + 2_900)], T + 3_100);
    assert_eq!(w.verdict("a", T + 3_100, None), Verdict::Suspect);
    // The writer's clock ahead and this one behind, each by the skew
    // allowed: still not proof.
    w.observe([live("i1", T + 5_000)], T + 5_100);
    assert_eq!(w.verdict("a", T + 5_100, None), Verdict::Suspect);
}

#[test]
fn a_write_after_the_failure_proves_the_node_alive_for_one_horizon() {
    let mut w = watch();
    w.observe([live("i1", T)], T);
    w.connect_failed("a", T + 3_000);
    // One ms past the failure plus twice the skew.
    w.observe([live("i1", T + 5_001)], T + 6_000);
    assert_eq!(w.verdict("a", T + 6_000, None), Verdict::Forward);
    // Not marked again while that is remembered,
    w.connect_failed("a", T + 7_000);
    assert_eq!(w.verdict("a", T + 7_000, None), Verdict::Forward);
    w.connect_failed("a", T + 15_999);
    w.observe([live("i1", T + 13_000)], T + 15_999);
    assert_eq!(w.verdict("a", T + 15_999, None), Verdict::Forward);
    // and again after one horizon: a node that was out of reach and
    // then dies is still noticed.
    w.observe([live("i1", T + 13_000)], T + 16_000);
    w.connect_failed("a", T + 16_100);
    assert_eq!(w.verdict("a", T + 16_100, None), Verdict::Suspect);
}

#[test]
fn later_failures_do_not_push_back_the_proof() {
    let mut w = watch();
    w.observe([live("i1", T)], T);
    w.connect_failed("a", T + 1_000);
    w.connect_failed("a", T + 5_000);
    w.observe([live("i1", T + 3_001)], T + 5_100);
    assert_eq!(w.verdict("a", T + 5_100, None), Verdict::Forward);
}

#[test]
fn a_restart_frees_what_the_older_process_held_for_a_kept_request() {
    let mut w = watch();
    w.observe([live("i1", T)], T + 11_000);
    let held_since = T + 11_500;
    assert!(matches!(
        w.verdict("a", held_since, Some(held_since)),
        Verdict::Stale { .. }
    ));
    w.observe([live("i2", T + 12_000)], T + 12_100);
    assert_eq!(
        w.verdict("a", T + 12_100, Some(held_since)),
        Verdict::Restarted
    );
    // A request that arrives now sees a live node like any other.
    assert_eq!(w.verdict("a", T + 12_200, None), Verdict::Forward);
    assert_eq!(
        w.verdict("a", T + 12_200, Some(T + 12_200)),
        Verdict::Forward
    );
}

#[test]
fn this_nodes_own_fence_is_a_hint_until_the_next_listing() {
    let mut w = watch();
    w.observe([live("i1", T)], T + 15_500);
    w.nudge("a");
    assert_eq!(w.verdict("a", T + 15_600, Some(T + 12_000)), Verdict::Free);
    // The listing shows the fence: free by its date.
    w.observe([seen("a", Some(NodeState::Fenced), "i1", T)], T + 16_000);
    assert_eq!(w.verdict("a", T + 16_000, Some(T + 12_000)), Verdict::Free);
    // A nudge for an object that is gone lasts one listing.
    w.nudge("gone");
    assert_eq!(w.verdict("gone", T + 16_000, None), Verdict::Free);
    w.observe([], T + 19_000);
    assert_eq!(w.verdict("gone", T + 19_000, None), Verdict::Forward);
    assert_eq!(
        w.verdict("a", T + 19_000, Some(T + 12_000)),
        Verdict::Forward
    );
}

#[test]
fn a_body_kept_as_last_read_neither_starts_nor_ends_a_wait() {
    // The node writes; then its reads fail for longer than the
    // horizon, and the body as last read is shown again: nothing was
    // read of it, so it stays as the last read showed it.
    let mut w = watch();
    w.observe([live("i1", T)], T + 100);
    let kept = |id: &str| if id == "a" { Shown::Kept } else { Shown::Read };
    w.observe_kept([live("i1", T)], kept, T + HORIZON + 5_000);
    assert_eq!(w.verdict("a", T + HORIZON + 5_000, None), Verdict::Forward);
    // A read that answers again judges it as before.
    w.observe([live("i1", T)], T + HORIZON + 6_000);
    assert!(matches!(
        w.verdict("a", T + HORIZON + 6_000, None),
        Verdict::Stale { .. }
    ));
    // This node's own fence holds while the fenced node's reads fail.
    w.nudge("a");
    w.observe_kept([live("i1", T)], kept, T + HORIZON + 7_000);
    assert_eq!(w.verdict("a", T + HORIZON + 7_000, None), Verdict::Free);
    // A node first shown kept is taken as shown.
    let mut w = watch();
    w.observe_kept([live("i1", T)], kept, T + 100);
    assert_eq!(w.verdict("a", T + 100, None), Verdict::Forward);
    // A node left out is still forgotten.
    w.observe_kept([], kept, T + 200);
    w.connect_failed("a", T + 300);
    assert_eq!(w.verdict("a", T + 300, None), Verdict::Forward);
    // A kept body other than the one the watch holds was read since by
    // another reader of the process (another app's round): taken.
    let mut w = watch();
    w.observe([live("i1", T)], T + 100);
    w.observe_kept(
        [seen("a", Some(NodeState::Fenced), "i1", T)],
        kept,
        T + 1_000,
    );
    assert!(matches!(
        w.verdict("a", T + 1_000, None),
        Verdict::Stopping { .. }
    ));
}

#[test]
fn a_live_body_first_shown_kept_is_in_view_and_a_stopped_one_takes_its_date() {
    // Another reader of the process last read it long ago, and this
    // watch never saw it: an old `live` body is no proof that its node
    // stopped writing (nothing here read it), so it is forwarded to.
    for shown in [Shown::Kept, Shown::Older] {
        let mut w = watch();
        w.observe_kept([live("i1", T)], |_| shown, T + HORIZON + 5_000);
        assert_eq!(
            w.verdict("a", T + HORIZON + 5_000, None),
            Verdict::Forward,
            "{shown:?}"
        );
        // A fenced or released one is judged by its date, as read.
        let mut w = watch();
        w.observe_kept(
            [seen("a", Some(NodeState::Fenced), "i1", T)],
            |_| shown,
            T + 1_000,
        );
        assert!(matches!(
            w.verdict("a", T + 1_000, None),
            Verdict::Stopping { .. }
        ));
    }
}

#[test]
fn this_nodes_own_fence_counts_only_while_the_node_looks_live() {
    // Known `released` with its actors free only later: a nudge (say,
    // a fence attempt that found it not live) does not free them early.
    let mut w = watch();
    w.observe([seen("a", Some(NodeState::Released), "i1", T)], T + 1_000);
    w.nudge("a");
    assert!(matches!(
        w.verdict("a", T + 1_000, None),
        Verdict::Stopping { .. }
    ));
}

#[test]
fn a_writer_whose_clock_stepped_back_stays_in_view_until_its_fence() {
    // Its bodies are all older than the newest the process read: the
    // watch keeps its last entry (in view), and a fence of it, newer
    // than any of its live bodies, is taken.
    let mut w = watch();
    w.observe([live("i1", T)], T + 100);
    let older = |id: &str| if id == "a" { Shown::Older } else { Shown::Read };
    w.observe_kept([live("i1", T - 2_000)], older, T + HORIZON + 5_000);
    assert_eq!(w.verdict("a", T + HORIZON + 5_000, None), Verdict::Forward);
    w.observe(
        [seen("a", Some(NodeState::Fenced), "i1", T - 2_000)],
        T + 20_000,
    );
    assert_eq!(w.verdict("a", T + 20_000, None), Verdict::Free);
}

#[test]
fn an_older_body_read_late_neither_restarts_nor_stales_a_node() {
    // i2 replaced i1; a stale read shows i1's last body again.
    let mut w = watch();
    w.observe([live("i1", T)], T + 100);
    w.observe([live("i2", T + 12_000)], T + 12_100);
    let held_since = T + 12_200;
    let older = |id: &str| if id == "a" { Shown::Older } else { Shown::Read };
    w.observe_kept([live("i1", T)], older, T + 12_300);
    assert_eq!(
        w.verdict("a", T + 12_300, Some(held_since)),
        Verdict::Forward
    );
    // A fenced node read again as its earlier live body: still fenced.
    let mut w = watch();
    w.observe([seen("a", Some(NodeState::Fenced), "i1", T)], T + 1_000);
    w.observe_kept([live("i1", T)], older, T + 16_000);
    assert_eq!(w.verdict("a", T + 16_000, None), Verdict::Free);
}

const RETRY: u64 = 1_100;
const JITTER: u64 = 400;

#[test]
fn only_a_suspect_stale_or_stopping_holder_within_the_deadline_is_waited_for() {
    let admit = |v, deadline| Waiter::admit(v, T, deadline, RETRY, JITTER).is_some();
    assert!(!admit(Verdict::Forward, T + 60_000));
    assert!(!admit(Verdict::Free, T + 60_000));
    assert!(!admit(Verdict::Restarted, T + 60_000));
    assert!(admit(Verdict::Suspect, T + 1));
    assert!(!admit(Verdict::Suspect, T));
    for v in [
        Verdict::Stale {
            free_at_ms: T + 5_000,
        },
        Verdict::Stopping {
            free_at_ms: T + 5_000,
            released: false,
        },
        Verdict::Stopping {
            free_at_ms: T + 5_000,
            released: true,
        },
    ] {
        assert!(admit(v, T + 5_001), "{v:?}");
        // The deadline comes before the actor can be free.
        assert!(!admit(v, T + 5_000), "{v:?}");
    }
}

#[test]
fn a_waiter_leaves_for_a_live_holder_and_expires_at_its_deadline() {
    let mut w = Waiter::admit(Verdict::Suspect, T, T + 20_000, RETRY, JITTER).unwrap();
    assert_eq!(w.held_since_ms(), T);
    assert_eq!(w.step(Verdict::Forward, T + 10), Step::Leave);
    assert_eq!(w.step(Verdict::Suspect, T + 20_000), Step::Expire);
    assert_eq!(w.step(Verdict::Free, T + 20_000), Step::Expire);
}

#[test]
fn a_suspect_or_released_holder_is_asked_about_once_per_retry() {
    for v in [
        Verdict::Suspect,
        Verdict::Stopping {
            free_at_ms: T + 9_000,
            released: true,
        },
    ] {
        let mut w = Waiter::admit(v, T, T + 20_000, RETRY, JITTER).unwrap();
        assert_eq!(
            w.step(v, T + 10),
            Step::Wait {
                until_ms: T + RETRY
            }
        );
        assert_eq!(w.step(v, T + RETRY), Step::Try);
        assert_eq!(
            w.step(v, T + RETRY + 1),
            Step::Wait {
                until_ms: T + 2 * RETRY
            }
        );
        // Counted from when the try came back.
        w.refused(T + RETRY + 300);
        assert_eq!(
            w.step(v, T + 2 * RETRY),
            Step::Wait {
                until_ms: T + 2 * RETRY + 300
            }
        );
    }
}

#[test]
fn a_stale_holder_is_not_asked_about_and_a_fenced_one_only_at_its_date() {
    let stale = Verdict::Stale {
        free_at_ms: T + 9_000,
    };
    let mut w = Waiter::admit(stale, T, T + 20_000, RETRY, JITTER).unwrap();
    for at in [T + 10, T + 9_500, T + 19_999] {
        assert_eq!(
            w.step(stale, at),
            Step::Wait {
                until_ms: T + 20_000
            }
        );
    }
    let fenced = Verdict::Stopping {
        free_at_ms: T + 9_000,
        released: false,
    };
    assert_eq!(
        w.step(fenced, T + 5_000),
        Step::Wait {
            until_ms: T + 9_001
        }
    );
}

#[test]
fn a_free_actor_is_asked_for_after_the_jitter_then_once_per_retry() {
    let stale = Verdict::Stale {
        free_at_ms: T + 9_000,
    };
    let mut w = Waiter::admit(stale, T, T + 20_000, RETRY, JITTER).unwrap();
    assert_eq!(
        w.step(Verdict::Free, T + 9_500),
        Step::Wait {
            until_ms: T + 9_500 + JITTER
        }
    );
    assert_eq!(w.step(Verdict::Free, T + 9_500 + JITTER), Step::Try);
    // Still held (another node's clock is behind): once per retry.
    w.refused(T + 10_000);
    assert_eq!(
        w.step(Verdict::Free, T + 10_050),
        Step::Wait {
            until_ms: T + 10_000 + RETRY
        }
    );
    assert_eq!(w.step(Verdict::Free, T + 10_000 + RETRY), Step::Try);
    // Never sooner than a retry after the request was first refused.
    let mut w = Waiter::admit(stale, T, T + 20_000, RETRY, 0).unwrap();
    assert_eq!(
        w.step(Verdict::Free, T + 100),
        Step::Wait {
            until_ms: T + RETRY
        }
    );
    // The jitter counts from each time the actor starts to look free.
    let mut w = Waiter::admit(stale, T, T + 20_000, RETRY, JITTER).unwrap();
    assert!(matches!(
        w.step(Verdict::Free, T + 5_000),
        Step::Wait { .. }
    ));
    assert!(matches!(w.step(stale, T + 5_100), Step::Wait { .. }));
    assert_eq!(
        w.step(Verdict::Free, T + 6_000),
        Step::Wait {
            until_ms: T + 6_000 + JITTER
        }
    );
}

#[test]
fn after_a_restart_the_actor_is_asked_for_once_then_left_to_the_new_process() {
    let stale = Verdict::Stale {
        free_at_ms: T + 9_000,
    };
    let mut w = Waiter::admit(stale, T, T + 20_000, RETRY, JITTER).unwrap();
    assert_eq!(
        w.step(Verdict::Restarted, T + 3_000),
        Step::Wait {
            until_ms: T + 3_000 + JITTER
        }
    );
    assert_eq!(w.step(Verdict::Restarted, T + 3_000 + JITTER), Step::Try);
    // Refused: the new process took the actor itself.
    w.refused(T + 3_500);
    assert_eq!(w.step(Verdict::Restarted, T + 3_600), Step::Leave);
}
