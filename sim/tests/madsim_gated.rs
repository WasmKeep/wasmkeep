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
use wasmkeep_cluster::tenure::ActivateFault;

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

/// The design is for an app whose records carry the head: it is given one.
fn app_of(rule: Rule, setting: Setting) -> Setting {
    Setting {
        recorded: setting.recorded || rule.by_record(),
        ..setting
    }
}

fn finds(rule: Rule, setting: Setting, steps: &[Step], by: Unsettled) {
    let o = run(rule, app_of(rule, setting), steps);
    assert!(
        o.violations.contains(&by),
        "{rule:?}: {:?}\n{}",
        o.violations,
        o.notes.join("\n")
    );
}

fn holds(rule: Rule, setting: Setting, steps: &[Step]) -> settled::Outcome {
    let o = run(rule, app_of(rule, setting), steps);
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
/// was left settled is served, and so is one whose history is not: its hold writes the
/// record, which the acquisition needed anyway.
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
    // Not settled: a node died with the actor and nothing uploaded. The anchor is a
    // write of the record, not of the history: served all the same, for one such write.
    let died = Step::Hold(Events::None, Ending::Dies);
    let steps = [WRITE, died, off, READ, READ, Step::Writes(true), READ];
    let before = holds(Rule::Designed, Setting::default(), &steps[..3]).served;
    let o = holds(Rule::Designed, Setting::default(), &steps);
    assert_eq!((o.served, o.anchors), (before + 3, 1));
    // Half an hour of silence proves nothing: the same write of the record.
    let steps = [WRITE, died, Step::Quiet, off, READ];
    let o = holds(Rule::Designed, Setting::default(), &steps);
    assert_eq!((o.served, o.anchors), (before + 1, 1));
}

/// The design on drawn runs: nothing told is taken back and the actor opens at the end.
/// The released server and the first repair are found by the same runs, but for the
/// refused anchor in front of a recorded head, which no draw of 200 has: its order is
/// written out above. So are the second draft's four orders, which no draw of 5,000 has.
#[test]
fn what_is_told_stays_on_every_seed() {
    let o = settled::safe_on_every_seed();
    println!(
        "the design: {} anchors for {} answers; tools kept {} histories and said \"provisional\" {} times",
        o.anchors, o.served, o.copies, o.provisional_said
    );
    assert!(o.anchors > 0 && o.served > 0 && o.copies > 0 && o.provisional_said > 0);
    for (rule, by) in [
        (Rule::Released, Unsettled::ToldAndLost),
        (Rule::Released, Unsettled::NeverOpens),
        (Rule::FirstRepair, Unsettled::ToldAndLost),
        (Rule::FirstRepair, Unsettled::PaidWhenClean),
        (Rule::StuckRepair, Unsettled::ToldAndLost),
        (Rule::StuckRepair, Unsettled::ToolOnAnotherBranch),
    ] {
        let seeds = settled::seeds_that_find(rule, by);
        println!("{rule:?}: {by:?} on {seeds} seeds");
        assert!(seeds > 0, "{rule:?}: {by:?} on no seed");
    }
}

/// The start of a hold, broken: the actor's code before the anchor takes a told history back,
/// and a hold that says that it runs the actor before its anchor is answered, and then does
/// not, puts its stamp on a history that it told nobody.
#[test]
fn a_start_in_another_order_is_caught() {
    for (fault, by, least) in [
        (ActivateFault::RunsFirst, Unsettled::ToldAndLost, 1),
        (ActivateFault::SaysSoFirst, Unsettled::SaidMore, 1),
    ] {
        let seeds = settled::seeds_that_find_with(Rule::Designed, fault, by);
        println!("{fault:?}: {by:?} on {seeds} seeds");
        assert!(seeds >= least, "{fault:?}: {by:?} on {seeds} seeds");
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
            recorded: true,
            ..setting
        };
        let o = run(Rule::Designed, setting, &steps);
        assert_eq!(o.from_a_snapshot_alone, 0, "seed {seed}");
    }
}

/// Second review, 1: a hold that restored the first upload names a witness and writes
/// nothing; the second upload lands; the tail's resolution takes it as the position to
/// reach, and the restore, which leaves it out, never reaches it.
#[test]
fn an_empty_tail_behind_a_late_upload() {
    let setting = Setting {
        recorded: true,
        ..Setting::default()
    };
    let [a, b] = TWO_ON_THEIR_WAY;
    let names = Step::Hold(Events::NamesWitness, Ending::Dies);
    let steps = [a, b, Step::Land, names, Step::Land, READ, WRITE, READ];
    finds(Rule::StuckRepair, setting, &steps, Unsettled::NeverOpens);
    holds(Rule::Designed, setting, &steps);
}

/// Second review, 2 and 3: a backup, or a restore to a point, reads the bucket after
/// the second upload landed, and takes the branch that the server leaves out.
#[test]
fn a_tool_that_reads_another_branch() {
    let setting = Setting {
        recorded: true,
        ..Setting::default()
    };
    let [a, b] = TWO_ON_THEIR_WAY;
    let steps = [a, b, Step::Land, READ, Step::Land, Step::Reader, READ];
    finds(
        Rule::StuckRepair,
        setting,
        &steps,
        Unsettled::ToolOnAnotherBranch,
    );
    let o = holds(Rule::Designed, setting, &steps);
    assert_eq!((o.copies, o.provisional_said), (1, 0));
    // What the record names is kept, also after a hold that died with nothing.
    let died = Step::Hold(Events::None, Ending::Dies);
    let o = holds(Rule::Designed, setting, &[WRITE, died, Step::Reader]);
    assert_eq!((o.copies, o.provisional_said), (1, 0));
    // An upload that landed late and that no record names is not kept: the tool says
    // "provisional".
    let o = holds(Rule::Designed, setting, &[a, b, Step::Land, Step::Reader]);
    assert_eq!((o.copies, o.provisional_said), (0, 1));
}

/// Second review, 4: a late upload whose parent is gone, in front of the recorded head.
/// Left out before anything is planned, it is no missing link.
#[test]
fn a_late_upload_without_its_parent() {
    use wasmkeep_cluster::local_heads::Requirement;
    use wasmkeep_cluster::recorded_head::{Completeness, Position};
    use wasmkeep_cluster::replication::Listing;
    let listing = || {
        Listing::from_keys([
            "snapshot/0000000000000002-0000000000000002.ltx",
            "wal/0000000000000002-0000000000000003-0000000000000001.ltx",
        ])
    };
    let floor = Requirement {
        head: Position::Known {
            generation: 2,
            txid: 2,
            checksum: 0,
        },
        set_at: 5,
        completeness: Completeness::Complete,
        in_bucket: None,
    };
    assert!(settled::decide(Rule::StuckRepair, listing(), Some(&floor)).is_err());
    let (_, plan) = settled::decide(Rule::Designed, listing(), Some(&floor)).unwrap();
    assert_eq!((plan.head().generation, plan.head().txid), (2, 2));
}

/// What the design does not reach: an app whose records carry no head has no stamp to
/// decide by, and a read can still be taken back there.
#[test]
fn an_app_without_the_recorded_head_is_as_before() {
    let [a, b] = TWO_ON_THEIR_WAY;
    let steps = [a, b, Step::Land, READ, Step::Land, READ];
    let o = run(Rule::Designed, Setting::default(), &steps);
    assert!(
        o.violations.contains(&Unsettled::ToldAndLost),
        "{:?}",
        o.violations
    );
}

// The review of the second draft: its orders 1, 3 and 7, each found in that draft.

const DIED: Step = Step::Hold(Events::None, Ending::Dies);
/// A hold stamps what a clean hold left, and dies with an upload on its way; the hold
/// right after it finds that stamp, so it writes none, and dies with an upload of its own
/// on its way. Two branches above one head, and the first one's hold is the stamp.
const TWO_ABOVE_A_STAMP: [Step; 4] = [
    WRITE,
    DIED,
    Step::Hold(Events::Write(Upload::OnItsWay), Ending::Dies),
    Step::Hold(Events::Write(Upload::OnItsWay), Ending::Dies),
];

/// Order 1: half an hour of silence bounds no upload. A hold ends before it restored
/// anything; the first upload lands; long after, a hold reads it, with no anchor in the
/// second draft, and dies; the second upload lands.
#[test]
fn a_late_landing_after_any_silence() {
    let [a, b, c, d] = TWO_ABOVE_A_STAMP;
    let read_and_die = Step::Hold(Events::Read, Ending::Dies);
    let steps = [
        a,
        b,
        c,
        d,
        Step::Fumble,
        Step::Land,
        Step::Quiet,
        read_and_die,
        Step::Quiet,
        Step::Land,
        READ,
    ];
    let setting = Setting::default();
    finds(Rule::SecondDraft, setting, &steps, Unsettled::ToldAndLost);
    // One write of the record more than the second draft made.
    let before = run(
        Rule::SecondDraft,
        app_of(Rule::SecondDraft, setting),
        &steps,
    )
    .anchors;
    assert_eq!(holds(Rule::Designed, setting, &steps).anchors, before + 1);
}

/// Order 3: a hold anchors the first upload, names a witness that never held a byte,
/// tells somebody and dies. The second upload lands. `accept-loss` gives up what only
/// the witness had: not the head that the bucket proved.
#[test]
fn an_accept_loss_keeps_what_the_bucket_proved() {
    let [a, b, c, d] = TWO_ABOVE_A_STAMP;
    let names = Step::Hold(Events::NamesWitness, Ending::Dies);
    let steps = [
        a,
        b,
        c,
        d,
        Step::Land,
        names,
        Step::Land,
        Step::AcceptLoss,
        READ,
    ];
    let setting = Setting {
        start_function: true,
        ..Setting::default()
    };
    finds(Rule::SecondDraft, setting, &steps, Unsettled::ToldAndLost);
    holds(Rule::Designed, setting, &steps);
}

/// Orders 1 and 7: a hold lists the first upload and stops before its anchor; the second
/// lands; a backup beside it applies that hold's test to what it lists, and keeps the
/// second; the hold anchors the first.
#[test]
fn a_reader_beside_an_acquiring_hold() {
    let [a, b, c, d] = TWO_ABOVE_A_STAMP;
    let go_on = Step::Resume(Events::Read, Ending::Released);
    let steps = [
        a,
        b,
        c,
        d,
        Step::Land,
        Step::Open,
        Step::Land,
        Step::Reader,
        go_on,
    ];
    let setting = Setting::default();
    finds(
        Rule::SecondDraft,
        setting,
        &steps,
        Unsettled::ToolOnAnotherBranch,
    );
    let o = holds(Rule::Designed, setting, &steps);
    assert_eq!((o.copies, o.provisional_said), (0, 1));
    // Once the hold has anchored, the same tool keeps what the record names.
    let steps = [
        a,
        b,
        c,
        d,
        Step::Land,
        Step::Open,
        Step::Land,
        go_on,
        Step::Reader,
    ];
    let o = holds(Rule::Designed, setting, &steps);
    assert_eq!((o.copies, o.provisional_said), (1, 0));
}

/// Orders 3 and 7: in the same window a restore to a point stages the second upload;
/// the hold anchors the first; the staged one is asked of the node, by its transaction
/// number alone.
#[test]
fn a_staged_restore_of_the_branch_left_out() {
    let [a, b, c, d] = TWO_ABOVE_A_STAMP;
    let go_on = Step::Resume(Events::Read, Ending::Released);
    let steps = [
        a,
        b,
        c,
        d,
        Step::Land,
        Step::Open,
        Step::Land,
        Step::Stage,
        go_on,
        Step::Install,
        READ,
    ];
    let setting = Setting::default();
    finds(
        Rule::SecondDraft,
        setting,
        &steps,
        Unsettled::ToolOnAnotherBranch,
    );
    let o = holds(Rule::Designed, setting, &steps);
    assert_eq!(o.provisional_said, 1);
}

/// Order 2 of the review: an anchor that landed and whose answer was lost. A backup
/// reads the record while the hold has yet to release, and keeps what it names. A
/// release that wrote the older stamp would take that back.
#[test]
fn a_landed_anchor_is_not_taken_back() {
    let [a, b, c, d] = TWO_ABOVE_A_STAMP;
    let steps = [
        a,
        b,
        c,
        d,
        Step::Land,
        Step::Open,
        Step::Resume(Events::Read, Ending::Released),
        Step::Reader,
        Step::Resume(Events::Read, Ending::Released),
        Step::Land,
        READ,
    ];
    let setting = Setting {
        anchors: &[Upload::Answered, Upload::OnItsWay],
        ..Setting::default()
    };
    let o = holds(Rule::Designed, setting, &steps);
    assert_eq!((o.copies, o.provisional_said), (1, 0));
    let taken_back = Setting {
        takes_back: true,
        ..setting
    };
    finds(
        Rule::Designed,
        taken_back,
        &steps,
        Unsettled::ToolOnAnotherBranch,
    );
}

// The switch of an app while it runs, and the idle pass that stamps (`support/switched.rs`).

use settled::switched::{Fault, Move, drawn_switched, run_switched};

const WRITES_AND_DIES: Step = Step::Hold(Events::Write(Upload::Answered), Ending::Dies);
const LOOK: [Move; 3] = [Move::Look(0), Move::Look(1), Move::Look(2)];

fn stays(with_head: bool, moves: &[Move]) -> (settled::Outcome, settled::switched::Cost) {
    let (o, cost) = run_switched(Setting::default(), Fault::None, with_head, moves);
    let notes = o.notes.join("\n");
    assert!(o.violations.is_empty(), "{:?}\n{notes}", o.violations);
    (o, cost)
}

/// While the gate is shut, a hold takes a late upload that goes on from the recorded head,
/// as the released server does, writes on it, is answered, and dies: the stamp stays the one
/// from before. Then the gate opens. The upload is of a hold below the stamp and not on the
/// chain to the head, and an acknowledged write stands on it.
#[test]
fn a_late_upload_that_was_built_on_before_the_gate_opened() {
    let [a, _] = TWO_ON_THEIR_WAY;
    let mut moves = vec![
        Move::On(0, a),
        Move::On(1, READ),
        Move::On(1, Step::Land),
        Move::On(2, WRITES_AND_DIES),
    ];
    moves.extend(LOOK);
    moves.push(Move::On(0, READ));
    stays(true, &moves);
}

/// A node asks about the gate, and hears "open" once it is no longer so: a node that read the
/// setting before it was written started meanwhile. What was told stays, and once that node
/// has switched the actor opens on it.
#[test]
fn an_open_gate_heard_after_an_older_node_started_loses_nothing() {
    let [a, _] = TWO_ON_THEIR_WAY;
    let mut moves = vec![
        Move::Kill(2),
        Move::Ask(0),
        Move::StartsLate(2),
        Move::On(1, a),
        // So that the next hold is not settled.
        Move::On(1, Step::Hold(Events::Read, Ending::Dies)),
        Move::Look(0),
        Move::On(0, READ),
        Move::On(2, Step::Land),
        Move::On(2, READ),
        Move::On(0, WRITES_AND_DIES),
        Move::Notice(2),
        Move::Look(2),
        Move::On(2, READ),
    ];
    let (o, _) = stays(true, &moves);
    assert_eq!(o.anchors, 1, "node 0 went by the record, and anchored");
    // Asked once that node is there, the gate is shut: as released, nobody anchors.
    moves.swap(1, 2);
    let (o, _) = stays(true, &moves);
    assert_eq!(o.anchors, 0);
}

/// How many of the drawn runs find something under `fault`, and what; how many histories the
/// passes stamped, and how many copies tools kept.
fn drawn_switches(fault: Fault) -> (std::collections::BTreeMap<Unsettled, u64>, u64, u64) {
    let mut found = std::collections::BTreeMap::new();
    let (mut stamped, mut copies) = (0, 0);
    // Some are rare in a draw.
    for seed in 0..wasmkeep_sim::seeds().max(20_000) {
        let (setting, with_head, moves) = drawn_switched(seed);
        let (o, cost) = run_switched(setting, fault, with_head, &moves);
        assert!(
            fault != Fault::None || o.violations.is_empty(),
            "seed {seed}: {:?}\n{}\n{moves:#?}",
            o.violations,
            o.notes.join("\n")
        );
        for v in o.violations {
            *found.entry(v).or_default() += 1;
        }
        stamped += cost.stamped;
        copies += o.copies;
    }
    (found, stamped, copies)
}

/// Three nodes switch while they serve, are killed and start again, one of them with the
/// setting as it was before; passes stamp beside them.
#[test]
fn a_switch_under_writes_keeps_what_was_told_on_every_seed() {
    let (_, stamped, copies) = drawn_switches(Fault::None);
    assert!(stamped > 1_000 && copies > 1_000, "{stamped} {copies}");
}

#[test]
fn a_server_without_heads_that_writes_over_one() {
    let (found, ..) = drawn_switches(Fault::WritesOver);
    assert!(found.contains_key(&Unsettled::ToldAndLost), "{found:?}");
}

#[test]
fn a_pass_that_proves_a_history_before_it_takes_the_actor() {
    let (found, ..) = drawn_switches(Fault::ProvesBefore);
    assert!(found.contains_key(&Unsettled::ToldAndLost), "{found:?}");
}

/// To wait until each node has said that it switched makes the actors reachable: one that did
/// not serves no record that has a head. What was told stays without that too.
#[test]
fn a_gate_that_opens_before_every_node_switched_loses_nothing() {
    let (found, ..) = drawn_switches(Fault::OpensAtOnce);
    assert!(found.is_empty(), "{found:?}");
}

/// A hold dies after a write, the next one only read and dies: provisional, and nobody calls
/// the actor again. The pass stamps it once. The next pass reads its record and nothing more,
/// a backup has it, and the next wake writes nothing for it.
#[test]
fn a_sleeping_actor_is_stamped_once() {
    let reads_and_dies = Step::Hold(Events::Read, Ending::Dies);
    let slept = [Move::On(0, WRITES_AND_DIES), Move::On(1, reads_and_dies)];
    let backup = Move::On(0, Step::Reader);
    let mut moves = LOOK.to_vec();
    moves.extend(slept);
    moves.push(backup);
    let (o, _) = stays(true, &moves);
    assert_eq!((o.copies, o.provisional_said), (0, 1));

    moves.extend([Move::Prove(2), Move::Stamp(2)]);
    let (_, once) = stays(true, &moves);
    assert_eq!(
        (once.gets, once.lists, once.puts, once.stamped),
        (2, 1, 2, 1)
    );
    moves.extend([Move::Prove(1), Move::Stamp(1), backup, Move::On(0, READ)]);
    let (o, twice) = stays(true, &moves);
    assert_eq!(
        (twice.gets, twice.lists, twice.puts, twice.stamped),
        (3, 1, 2, 1)
    );
    assert_eq!((o.copies, o.anchors), (1, 0));
}
