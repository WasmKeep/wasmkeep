//! `LINKED_INTERFACES` is every interface of the `wasmkeep:*` packages in
//! `wit/`, and nothing else: a deploy judges a component's imports by it
//! (ADR 0052, section 9), so an interface added to the WIT without it would
//! be refused, and one listed but not in the WIT would be let through.
//! The WASI 0.3 world beside it (`wasi3/`) adds no `wasmkeep:*`
//! interface of its own.

#![allow(clippy::unwrap_used)] // test code

use std::collections::BTreeSet;

use wit_parser::Resolve;

fn wasmkeep_interfaces(resolve: &Resolve) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for (_, package) in &resolve.packages {
        if package.name.namespace != "wasmkeep" {
            continue;
        }
        for name in package.interfaces.keys() {
            out.insert(package.name.interface_id(name));
        }
    }
    out
}

#[test]
fn the_list_is_every_wasmkeep_interface_of_the_wit() {
    let mut resolve = Resolve::default();
    resolve.push_dir(wasmkeep_wit::WIT_DIR).unwrap();
    let listed: BTreeSet<String> = wasmkeep_wit::LINKED_INTERFACES
        .iter()
        .chain(wasmkeep_wit::DECLARED_NOT_LINKED)
        .map(|s| (*s).to_owned())
        .collect();
    assert_eq!(wasmkeep_interfaces(&resolve), listed);
    assert_eq!(
        listed.len(),
        wasmkeep_wit::LINKED_INTERFACES.len() + wasmkeep_wit::DECLARED_NOT_LINKED.len(),
        "an interface is both linked and declared not linked"
    );
}

/// An interface declared but not linked yet is refused at deploy, as one
/// the build does not know.
#[test]
fn an_interface_declared_but_not_linked_is_named() {
    for name in wasmkeep_wit::DECLARED_NOT_LINKED {
        assert_eq!(wasmkeep_wit::unlinked_import([*name]), Some(*name));
    }
}

#[test]
fn the_wasi_0_3_world_adds_no_wasmkeep_interface() {
    let mut resolve = Resolve::default();
    resolve.push_dir(wasmkeep_wit::WIT_DIR).unwrap();
    let before = wasmkeep_interfaces(&resolve);
    resolve
        .push_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/wasi3"))
        .unwrap();
    assert_eq!(wasmkeep_interfaces(&resolve), before);
}

#[test]
fn an_interface_or_version_not_listed_is_named() {
    use wasmkeep_wit::unlinked_import;
    assert_eq!(
        unlinked_import([
            "wasi:cli/stdout@0.2.12",
            "wasmkeep:actor/storage@0.2.0",
            "wasmkeep:connect/postgres@0.1.0",
        ]),
        None
    );
    assert_eq!(
        unlinked_import([
            "wasmkeep:actor/storage@0.2.0",
            "wasmkeep:actor/storage-async@0.3.0"
        ]),
        Some("wasmkeep:actor/storage-async@0.3.0")
    );
    assert_eq!(
        unlinked_import(["wasmkeep:actor/storage@0.2.1"]),
        Some("wasmkeep:actor/storage@0.2.1")
    );
    assert_eq!(
        unlinked_import(["wasmkeep:connect/mysql@0.1.0"]),
        Some("wasmkeep:connect/mysql@0.1.0")
    );
}
