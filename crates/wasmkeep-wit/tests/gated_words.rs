//! What `exec-durable` promises is not the same in a class with gated
//! writes (ADR 0067): the interface says so, and every SDK that has words
//! of its own for the call says it with the same sentence.

#![allow(clippy::unwrap_used)] // test code

use std::path::Path;

/// The sentence, as each SDK's comment on its `exec-durable` has it.
const SENTENCE: &str = "In a class with gated writes it returns once the write is committed on \
    this node: the host holds back what leaves the actor until the bucket has the write, and \
    flush is the call that waits for the bucket.";

/// Each SDK's file with its own words for the call. The Rust SDK and the
/// TypeScript declarations carry the interface's text.
const SDKS: [&str; 10] = [
    "sdks/blood/wasmkeep.blood",
    "sdks/c/wasmkeep.h",
    "sdks/d/wasmkeep.d",
    "sdks/go/wasmkeep/storage_std.go",
    "sdks/go/wasmkeep/storage_tinygo.go",
    "sdks/goose/wasmkeep.goose",
    "sdks/moonbit/wasmkeep/wasmkeep.mbt",
    "sdks/python/wasmkeep/__init__.py",
    "sdks/typescript/src/storage.ts",
    "sdks/zig/wasmkeep.zig",
];

/// The text without what marks a comment, on one line.
fn plain(text: &str) -> String {
    text.lines()
        .map(|line| line.trim().trim_start_matches(['/', '*', '#']).trim())
        .collect::<Vec<_>>()
        .join(" ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn read(path: &str) -> String {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    std::fs::read_to_string(root.join(path)).unwrap()
}

#[test]
fn every_sdk_says_what_exec_durable_means_in_a_gated_class() {
    let sentence = plain(SENTENCE);
    for path in SDKS {
        assert!(
            plain(&read(path)).contains(&sentence),
            "{path} does not say what exec-durable means in a class with gated writes"
        );
    }
}

#[test]
fn the_interface_says_it_at_the_call_and_at_flush() {
    let wit = plain(&read("crates/wasmkeep-wit/wit/actor.wit"));
    for want in [
        "Not so in a class with `gated` writes: there it returns once the write is committed on \
         this node",
        "Code that must know that the bucket has it calls `flush`.",
        "Nor does it change in one with `gated` writes, where it is the call that waits for the \
         bucket.",
    ] {
        assert!(
            wit.contains(&plain(want)),
            "the interface does not say: {want}"
        );
    }
    let declared = plain(&read(
        "sdks/typescript/types/interfaces/wasmkeep-actor-storage.d.ts",
    ));
    assert!(declared.contains("Not so in a class with `gated` writes"));
}
