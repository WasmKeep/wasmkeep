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

use gated::{Switch, Violation, caught, safe};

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
