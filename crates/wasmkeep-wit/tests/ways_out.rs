//! The closed list of what leaves an actor (ADR 0067, section 2): every
//! function that the `actor` world imports is in `ways_out::TABLE`, and the
//! table names nothing else.

#![allow(clippy::unwrap_used)] // test code

use std::collections::BTreeSet;

use wasmkeep_wit::ways_out::{self, ALL, TABLE, Way};
use wit_parser::{Resolve, WorldItem};

/// Every function that the `actor` world imports, with its interface.
fn imports() -> Vec<(String, String)> {
    let mut resolve = Resolve::default();
    let (package, _) = resolve.push_dir(wasmkeep_wit::WIT_DIR).unwrap();
    let world = resolve.select_world(&[package], Some("actor")).unwrap();
    let mut out = Vec::new();
    for item in resolve.worlds[world].imports.values() {
        match item {
            WorldItem::Interface { id, .. } => {
                let name = resolve.id_of(*id).unwrap();
                for function in resolve.interfaces[*id].functions.keys() {
                    out.push((name.clone(), function.clone()));
                }
            }
            WorldItem::Function(f) => out.push((String::new(), f.name.clone())),
            WorldItem::Type { .. } => {}
        }
    }
    assert!(out.len() > 100, "the world was not read: {}", out.len());
    out
}

#[test]
fn every_import_of_the_actor_world_is_on_one_side() {
    let unsorted: Vec<String> = imports()
        .iter()
        .filter(|(i, f)| ways_out::way(i, f).is_none())
        .map(|(i, f)| format!("{i} {f}"))
        .collect();
    assert!(
        unsorted.is_empty(),
        "not in ways_out::TABLE, so neither held back nor let through: {unsorted:#?}"
    );
}

/// The other direction: a row that names no import of the world is stale,
/// and one of an interface of the host's own never stands for "all".
#[test]
fn the_table_names_only_what_the_world_imports_and_each_once() {
    let imports = imports();
    let mut seen = BTreeSet::new();
    for (interface, function, _) in TABLE {
        assert!(
            seen.insert((interface, function)),
            "{interface} {function} twice"
        );
        if *function == ALL {
            assert!(
                interface.starts_with("wasi:"),
                "{interface}: each function of a wasmkeep interface is named"
            );
            assert!(
                imports.iter().any(|(i, _)| i == interface),
                "{interface} is not imported"
            );
        } else {
            assert!(
                imports.iter().any(|(i, f)| i == interface && f == function),
                "{interface} {function} is not imported"
            );
        }
    }
}

/// A row that names a function is found before the row of its interface.
#[test]
fn a_named_function_goes_before_its_interface() {
    assert_eq!(
        ways_out::way(ways_out::WASI_HTTP_TYPES, ways_out::ANSWER_SET),
        Some(Way::Held)
    );
    assert_eq!(
        ways_out::way(ways_out::WASI_HTTP_TYPES, ways_out::REQUEST_BODY),
        Some(Way::StaysOpen)
    );
    assert_eq!(
        ways_out::way(ways_out::WASI_HTTP_TYPES, "[constructor]fields"),
        Some(Way::Inside)
    );
    assert_eq!(ways_out::way(ways_out::ACTORS, "call"), Some(Way::Leaves));
    assert_eq!(ways_out::way(ways_out::ACTORS, "call-all"), None);
    assert_eq!(ways_out::way("wasi:sockets/tcp@0.2.12", "connect"), None);
}

/// What passes without waiting is the short list of the ADR, and nothing
/// of a connector, a file, a socket or a call.
#[test]
fn what_passes_without_waiting_is_the_short_list() {
    let inside: BTreeSet<String> = TABLE
        .iter()
        .filter(|(i, _, way)| i.starts_with("wasmkeep:") && !way.waits())
        .map(|(i, f, _)| ways_out::spoken(i, f))
        .collect();
    let listed = [
        "storage.exec",
        "storage.exec-durable",
        "storage.query",
        "storage.delete-self",
        "storage.delete-self-durable",
        "storage.flush",
        "alarms.set-alarm",
        "alarms.get-alarm",
        "alarms.clear-alarm",
        "actors.self-address",
        "websockets.connections",
        "env.get",
        "webhook.verify",
    ];
    assert_eq!(inside, listed.iter().map(|s| (*s).to_owned()).collect());
}

#[test]
fn a_call_is_spoken_as_its_author_writes_it() {
    assert_eq!(ways_out::spoken(ways_out::ACTORS, "call"), "actors.call");
    assert_eq!(
        ways_out::spoken(
            ways_out::POSTGRES_TRANSACTIONS,
            "[method]transaction.commit"
        ),
        "postgres-transactions.transaction.commit"
    );
    assert_eq!(
        ways_out::spoken(ways_out::WASI_HTTP_OUTGOING, ways_out::HANDLE),
        "outgoing-handler.handle"
    );
}
