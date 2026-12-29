//! ADR 0067, before any of it is built: answers held until their write is durable.
//! Run with RUSTFLAGS='--cfg madsim' WASMKEEP_SIM_SEEDS=200 cargo test
//! -p wasmkeep-sim --locked --test madsim_gated --target-dir target/madsim.

#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "support/bucket.rs"]
mod bucket;
#[path = "support/gated.rs"]
mod gated;
#[path = "support/runtime.rs"]
mod runtime;
#[path = "support/settled.rs"]
mod settled;

use gated::{Switch, Violation, caught, safe};
use settled::{Ending, Events, Rule, Setting, Step, Upload, Violation as Unsettled, run};

/// The five checks hold on every seed, and every order that they are for occurred.
#[test]
fn nothing_told_is_lost_and_every_order_occurs() {
    let counts = safe(Switch::Safe);
    println!("{counts:#?}");
    assert_eq!(counts.missing(), Vec::<String>::new(), "{counts:#?}");
}

#[test]
fn an_answer_sent_at_its_commit() {
    caught(Switch::SentAtCommit, Violation::ToldAndLost);
}

#[test]
fn a_read_that_is_not_held() {
    caught(Switch::ReadsNotHeld, Violation::ToldAndLost);
}

#[test]
fn a_gate_opened_by_the_captured_position() {
    caught(Switch::OpenAtCapture, Violation::ToldAndLost);
}

#[test]
fn a_gate_opened_by_a_late_upload() {
    caught(Switch::LateUploadOpens, Violation::ToldAndLost);
}

#[test]
fn a_call_without_a_flush() {
    caught(Switch::CallWithoutFlush, Violation::ToldAndLost);
}

#[test]
fn a_frame_sent_at_the_position_of_its_head() {
    caught(Switch::PieceAtHead, Violation::ToldAndLost);
}

#[test]
fn a_flush_that_means_a_commit() {
    caught(Switch::FlushIsCommit, Violation::ToldAndLost);
}

#[test]
fn a_gate_that_outlives_its_hold() {
    caught(Switch::GateOfTheActor, Violation::ToldAndLost);
}

#[test]
fn a_hold_released_before_it_ended() {
    caught(Switch::ReleasedFirst, Violation::NoOrder);
}

#[test]
fn answers_settled_by_the_next_event() {
    caught(Switch::SettledByTheNextEvent, Violation::NotSettled);
}

#[test]
fn a_delete_answered_before_its_reset() {
    caught(Switch::DeleteBeforeReset, Violation::ToldAndLost);
}

#[test]
fn a_restored_history_taken_for_durable() {
    caught(Switch::RestoredIsDurable, Violation::ToldAndLost);
}

#[test]
fn a_capture_that_waits_for_the_event() {
    caught(Switch::CaptureBetweenEvents, Violation::NotSettled);
}

#[test]
fn two_actors_that_wait_for_each_other() {
    caught(
        Switch::NoFlushAndCaptureBetweenEvents,
        Violation::Standstill,
    );
}

#[test]
fn a_failed_answer_said_to_have_not_run() {
    caught(Switch::FailedAsNotRun, Violation::RanTwice);
}

#[test]
fn a_gate_that_closes_after_the_release_is_harmless() {
    safe(Switch::GateClosedLast);
}

// What a hold restored, and when it may be told (`support/settled.rs`): each order that the
// review of the first repair found, with the server it was found in, and with the design.

const READ: Step = Step::Hold(Events::Read, Ending::Released);
const WRITE: Step = Step::Hold(Events::Write(Upload::Answered), Ending::Released);
/// A hold whose second write is on its way when it dies, then the hold right after it,
/// which restores without that write and dies with one of its own on its way.
const TWO_ON_THEIR_WAY: [Step; 2] = [
    Step::Hold(Events::WriteThen(Upload::OnItsWay), Ending::Dies),
    Step::Hold(Events::Write(Upload::OnItsWay), Ending::Dies),
];

fn finds(rule: Rule, setting: Setting, steps: &[Step], by: Unsettled) {
    let o = run(rule, setting, steps);
    assert!(
        o.violations.contains(&by),
        "{rule:?}: {:?}\n{}",
        o.violations,
        o.notes.join("\n")
    );
}

fn holds(rule: Rule, setting: Setting, steps: &[Step]) -> settled::Outcome {
    let o = run(rule, setting, steps);
    assert!(
        o.violations.is_empty(),
        "{rule:?}: {:?}\n{}",
        o.violations,
        o.notes.join("\n")
    );
    o
}

/// The order of the first report: the first upload lands, a third hold reads it, the
/// second lands.
#[test]
fn a_read_taken_back_by_a_late_upload() {
    let [a, b] = TWO_ON_THEIR_WAY;
    let steps = [a, b, Step::Land, READ, Step::Land, READ];
    finds(
        Rule::Released,
        Setting::default(),
        &steps,
        Unsettled::ToldAndLost,
    );
    holds(Rule::FirstRepair, Setting::default(), &steps);
    holds(Rule::Designed, Setting::default(), &steps);
}

/// The same in an app whose records carry the head: the third hold records what it read
/// with its own stamp, and no node opens the actor again.
#[test]
fn a_recorded_head_behind_a_late_upload() {
    let setting = Setting {
        recorded: true,
        ..Setting::default()
    };
    let [a, b] = TWO_ON_THEIR_WAY;
    let steps = [a, b, Step::Land, READ, Step::Land, READ, WRITE, READ];
    finds(Rule::Released, setting, &steps, Unsettled::NeverOpens);
    holds(Rule::Designed, setting, &steps);
}

/// Review, 1: a start function reads and sends before the row is up, and the node dies.
#[test]
fn a_start_function_that_tells_before_the_anchor() {
    let [a, b] = TWO_ON_THEIR_WAY;
    let died = Step::Hold(Events::None, Ending::Dies);
    let steps = [a, b, Step::Land, died, Step::Land, READ];
    for anchors in [&[][..], &[Upload::OnItsWay], &[Upload::Lost]] {
        let setting = Setting {
            start_function: true,
            anchors,
            ..Setting::default()
        };
        finds(Rule::FirstRepair, setting, &steps, Unsettled::ToldAndLost);
        holds(Rule::Designed, setting, &steps);
    }
}

/// Review, 2: a reset over an empty history lands late, above a later hold's first
/// snapshot, which is all that this hold uploaded.
#[test]
fn a_first_snapshot_behind_a_late_reset() {
    let setting = Setting {
        local_database: true,
        ..Setting::default()
    };
    let steps = [Step::ExpireEmpty(Upload::OnItsWay), READ, Step::Land, READ];
    for rule in [Rule::Released, Rule::FirstRepair] {
        finds(rule, setting, &steps, Unsettled::ToldAndLost);
    }
    let o = holds(Rule::Designed, setting, &steps);
    assert!(o.from_a_snapshot_alone > 0, "the order did not occur");
}

/// Review, 3: the anchor is refused, the hold records what it restored all the same, and
/// the other upload lands in front of it.
#[test]
fn a_refused_anchor_that_leaves_a_head_nobody_can_prove() {
    let setting = Setting {
        recorded: true,
        ..Setting::default()
    };
    let [a, b] = TWO_ON_THEIR_WAY;
    let (off, on) = (Step::Writes(false), Step::Writes(true));
    let steps = [
        a,
        b,
        Step::Land,
        off,
        READ,
        on,
        Step::Land,
        READ,
        WRITE,
        READ,
    ];
    finds(Rule::FirstRepair, setting, &steps, Unsettled::NeverOpens);
    holds(Rule::Designed, setting, &steps);
}

/// Review, 4: an actor that ended. A delete's reset lands late; a hold in between left
/// an anchor on its way above the rows of before; `on-init` sees the empty actor and
/// sends something; the anchor lands.
#[test]
fn an_ended_actor_that_comes_back() {
    let setting = Setting {
        anchors: &[Upload::OnItsWay],
        ..Setting::default()
    };
    let steps = [
        WRITE,
        Step::Hold(Events::Delete(Upload::OnItsWay), Ending::Dies),
        READ,
        Step::Land,
        Step::Hold(Events::Write(Upload::Lost), Ending::Dies),
        Step::Land,
        READ,
    ];
    finds(Rule::FirstRepair, setting, &steps, Unsettled::ToldAndLost);
    holds(Rule::Designed, setting, &steps);
}

/// Review, 5: every wake after an idle pass paid a row, which made the next pass's work.
/// With the word in the record, none does; a crash that left nothing costs one, once.
#[test]
fn an_idle_pass_between_two_wakes_costs_nothing() {
    let mut steps = vec![WRITE];
    for _ in 0..6 {
        steps.extend([Step::Pass, READ]);
    }
    let o = run(Rule::FirstRepair, Setting::default(), &steps);
    assert!(
        o.violations.contains(&Unsettled::PaidWhenClean),
        "{:?}",
        o.violations
    );
    assert_eq!(o.anchors, 6);
    assert_eq!(holds(Rule::Designed, Setting::default(), &steps).anchors, 0);
    // Without a pass: every second wake, and none.
    let steps = [WRITE, READ, READ, READ, READ, READ, READ];
    assert_eq!(
        run(Rule::FirstRepair, Setting::default(), &steps).anchors,
        3
    );
    assert_eq!(holds(Rule::Designed, Setting::default(), &steps).anchors, 0);
    // A node dies with the actor and nothing uploaded: one row, and none after it.
    let died = Step::Hold(Events::None, Ending::Dies);
    let mut steps = vec![WRITE, died];
    for _ in 0..6 {
        steps.extend([READ, Step::Pass]);
    }
    assert_eq!(holds(Rule::Designed, Setting::default(), &steps).anchors, 1);
    // It dies after an upload of its own: what it left is the end, at no cost.
    let steps = [
        WRITE,
        Step::Hold(Events::Write(Upload::Answered), Ending::Dies),
        READ,
        READ,
    ];
    assert_eq!(holds(Rule::Designed, Setting::default(), &steps).anchors, 0);
}

/// Review, 6: while the bucket takes no object of a history. A reader of a history that
/// was left settled is served; one that is not is refused, and served once the bucket is
/// back.
#[test]
fn a_reader_while_the_bucket_takes_no_writes() {
    let off = Step::Writes(false);
    let steps = [WRITE, Step::Pass, off, READ, READ];
    finds(
        Rule::FirstRepair,
        Setting::default(),
        &steps,
        Unsettled::RefusedWhenSettled,
    );
    let before = holds(Rule::Designed, Setting::default(), &steps[..3]).served;
    let o = holds(Rule::Designed, Setting::default(), &steps);
    assert_eq!((o.served, o.anchors), (before + 2, 0));
    // Not settled: a node died with the actor and nothing uploaded.
    let died = Step::Hold(Events::None, Ending::Dies);
    let steps = [WRITE, died, off, READ, READ, Step::Writes(true), READ];
    let before = holds(Rule::Designed, Setting::default(), &steps[..3]).served;
    let o = holds(Rule::Designed, Setting::default(), &steps);
    assert_eq!(
        (o.served, o.anchors),
        (before + 1, 1),
        "served only once the bucket is back"
    );
    // Half an hour of silence settles it with no upload.
    let steps = [WRITE, died, Step::Quiet, off, READ];
    let o = holds(Rule::Designed, Setting::default(), &steps);
    assert_eq!((o.served, o.anchors), (before + 1, 0));
}

/// The design on drawn runs: nothing told is taken back and the actor opens at the end.
/// The released server and the first repair are found by the same runs, but for the
/// refused anchor in front of a recorded head, which no draw of 200 has: its order is
/// written out above.
#[test]
fn what_is_told_stays_on_every_seed() {
    let (anchors, served) = settled::safe_on_every_seed();
    println!("the design: {anchors} anchors for {served} answers");
    assert!(anchors > 0 && served > 0);
    for (rule, by) in [
        (Rule::Released, Unsettled::ToldAndLost),
        (Rule::Released, Unsettled::NeverOpens),
        (Rule::FirstRepair, Unsettled::ToldAndLost),
        (Rule::FirstRepair, Unsettled::PaidWhenClean),
    ] {
        let seeds = settled::seeds_that_find(rule, by);
        println!("{rule:?}: {by:?} on {seeds} seeds");
        assert!(seeds > 0, "{rule:?}: {by:?} on no seed");
    }
}

/// A premise of the released server that the model keeps: but for a database that lay on
/// the node before, nobody is told from a history that is one snapshot and nothing else.
#[test]
fn nobody_is_told_from_a_snapshot_alone_without_a_local_database() {
    for seed in 0..wasmkeep_sim::seeds() {
        let (setting, steps) = settled::drawn(seed);
        let setting = Setting {
            local_database: false,
            ..setting
        };
        let o = run(Rule::Designed, setting, &steps);
        assert_eq!(o.from_a_snapshot_alone, 0, "seed {seed}");
    }
}
