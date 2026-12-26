//! The hold of a sharded map (ADR 0049, section 9) is a value of its shard
//! class's configuration. While it is set, a repair may be between two steps, with
//! two shards that would serve one range: a deploy lifts it on purpose, never by
//! leaving it out. **That is for each map by itself:** a value that names fewer, as in
//! an older copy of a file, says nothing about the others.
use std::collections::{BTreeMap, BTreeSet};

use super::{DeployError, Settings};
use crate::env::Vars;

/// The configuration value, as the SDKs read it.
pub const HOLD: &str = "WASMKEEP_SHARD_HOLD";
/// Every map of the class.
const ALL: &str = "*";

/// The maps that these values hold, as the SDKs read them (`hold_names`).
fn holds(vars: Option<&Vars>) -> BTreeSet<&str> {
    let value = vars.and_then(|v| v.get(HOLD)).map_or("", String::as_str);
    let names = value.split(|c: char| c == ',' || c.is_whitespace());
    names.filter(|m| !m.is_empty()).collect()
}

fn list<'a>(maps: impl IntoIterator<Item = &'a str>, between: &str) -> String {
    maps.into_iter().collect::<Vec<_>>().join(between)
}

/// What is held before and not after, in words; `None`: nothing.
fn opened(before: Option<&Vars>, after: Option<&Vars>) -> Option<String> {
    let (before, after) = (holds(before), holds(after));
    if after.contains(ALL) {
        return None;
    }
    if before.contains(ALL) {
        return Some(match list(after, ", ") {
            none if none.is_empty() => "every map".into(),
            maps => format!("every map but {maps}"),
        });
    }
    let maps = list(before.difference(&after).copied(), ", ");
    (!maps.is_empty()).then_some(maps)
}

/// What a deploy does to the holds of a class, for its plan.
pub(super) fn lines(class: &str, before: Option<&Vars>, after: Option<&Vars>) -> Vec<String> {
    let mut lines = Vec::new();
    lines.extend(opened(before, after).map(|maps| format!("{class}: lifted from {maps}")));
    lines.extend(opened(after, before).map(|maps| format!("{class}: set for {maps}")));
    lines
}

/// The object of a version, beside its manifest, that says which holds it lifted. For
/// whoever wonders later why a map was opened: no node reads it, and the `wasmkeep` of
/// before 0.21 does not write it.
pub(super) const LIFTED: &str = "lifted-holds";

/// What that object says of the change from `before` to `after`; `None`: it lifts none.
pub(super) fn lifted(before: &Settings, after: &Settings) -> Option<Vec<u8>> {
    let mut text = String::new();
    for (class, vars) in &before.config {
        if let Some(maps) = opened(Some(vars), after.config.get(class)) {
            text.push_str(&format!("{class}: {maps}\n"));
        }
    }
    (!text.is_empty()).then(|| text.into_bytes())
}

/// The maps that these values hold, in the order of their names: `*` is every map.
pub fn held(vars: &Vars) -> BTreeSet<String> {
    holds(Some(vars)).into_iter().map(str::to_owned).collect()
}

/// Puts the maps that `deployed` holds back into `values`, where a layer over it named
/// others: one node without them would serve what the others do not.
pub(crate) fn keep(deployed: &Vars, values: &mut Vars) {
    let (there, held) = (held(values), held(deployed));
    if !held.is_subset(&there) {
        let all: Vec<_> = there.union(&held).cloned().collect();
        values.insert(HOLD.to_owned(), all.join(","));
    }
}

/// Whether `value` (that of a class's hold) names this map, by its name or by `*`.
pub fn names(value: &str, map: &str) -> bool {
    let vars = Vars::from([(HOLD.to_owned(), value.to_owned())]);
    let held = holds(Some(&vars));
    held.contains(ALL) || held.contains(map)
}

/// A table that the shards of a map make, in every SDK that has them.
const SHARDS: &[u8] = b"wasmkeep_shard_ranges";

/// Whether this component has the shards of a map in it.
pub(super) fn has_shards(wasm: &[u8]) -> bool {
    wasm.windows(SHARDS.len()).any(|w| w == SHARDS)
}

/// What to say where the values of these classes, which have the shards of maps, are
/// lost: no check can compare what they held.
pub(super) fn unknown(classes: &[&str]) -> Option<String> {
    let first = classes.first()?;
    Some(format!(
        "nothing can say which sharded maps of {} were held for a repair ({HOLD}), and this deploy \
         holds only those that it names. If one is under repair, name it: --config {first}=FILE",
        classes.join(", ")
    ))
}

/// `--lift-hold CLASS`, or `CLASS/MAP`.
fn parts(lift: &str) -> (&str, Option<&str>) {
    match lift.split_once('/') {
        Some((class, map)) => (class, Some(map)),
        None => (lift, None),
    }
}

/// Takes what `lift` names out of the configuration that a deploy with flags keeps for
/// a class.
pub(super) fn lift(config: &mut BTreeMap<String, Vars>, lift: &str) {
    let (class, map) = parts(lift);
    let Some(vars) = config.get_mut(class) else {
        return;
    };
    let mut maps = holds(Some(vars));
    match map {
        Some(map) => {
            maps.remove(map);
        }
        None => maps.clear(),
    }
    let left = list(maps, ",");
    if left.is_empty() {
        vars.remove(HOLD);
        if vars.is_empty() {
            config.remove(class);
        }
    } else {
        vars.insert(HOLD.to_owned(), left);
    }
}

/// Refuses a next version that lifts the hold of a map which nobody asked to lift.
pub(super) fn check(
    app: &str,
    (before, after): (&Settings, &Settings),
    known: impl Fn(&str) -> bool,
    lift: &BTreeSet<String>,
) -> Result<(), DeployError> {
    let refused = |why: String| {
        Err(DeployError::Refused(format!(
            "{app}: {why}. Nothing was written"
        )))
    };
    for asked in lift {
        let (class, map) = parts(asked);
        if !known(class) {
            return Err(DeployError::Invalid(
                class.to_owned(),
                "--lift-hold for a class that this app does not have".into(),
            ));
        }
        let (was, still) = (before.config.get(class), after.config.get(class));
        let held = holds(still);
        // It asks for something that this version does not do.
        let contradicts = match map {
            _ if held.contains(ALL) => true,
            Some(map) => held.contains(map),
            None => !held.is_empty() && opened(was, still).is_none(),
        };
        if contradicts {
            let one = if map.is_some() && held.contains(ALL) {
                ". `*` holds every map of the class: name instead those that stay held"
            } else {
                ": take out of that line what is to be lifted"
            };
            let maps = list(held, ",");
            return refused(format!(
                "--lift-hold {asked}, but the configuration to deploy still says {HOLD}={maps}{one}"
            ));
        }
    }
    for (class, vars) in &before.config {
        if lift.contains(class) {
            continue;
        }
        // Without the maps that are lifted by name.
        let mut left = BTreeMap::from([(class.clone(), vars.clone())]);
        for asked in lift.iter().filter(|l| parts(l).0 == class) {
            self::lift(&mut left, asked);
        }
        let Some(maps) = opened(left.get(class), after.config.get(class)) else {
            continue;
        };
        let now = list(holds(Some(vars)), ",");
        let one = if maps.contains([',', ' ']) {
            String::new()
        } else {
            format!(", or --lift-hold {class}/{maps}")
        };
        return refused(format!(
            "class {class} holds sharded maps ({HOLD}={now}), and what is to be deployed does \
             not name {maps}: the shards would take writes again, also in the middle of a \
             repair. To keep the hold, put {HOLD}={now} into the class's configuration (the \
             file that `config` names in the project file, or --config {class}=FILE). To lift \
             it on purpose, once `check` of each map is clean: --lift-hold {class}{one}"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vars(hold: &str) -> Vars {
        Vars::from([(HOLD.to_owned(), hold.to_owned())])
    }
    fn settings(hold: Option<&str>) -> Settings {
        let config = hold.map(|h| ("kv".to_owned(), vars(h)));
        Settings {
            config: config.into_iter().collect(),
            ..Settings::default()
        }
    }

    #[test]
    fn each_map_that_is_not_named_any_more_is_told() {
        let says = |before: &str, after: &str| lines("kv", Some(&vars(before)), Some(&vars(after)));
        for (before, after) in [
            ("", ""),
            ("a", "a"),
            ("a,b", " b\ta "),
            ("*", "*"),
            ("*,a", "*"),
        ] {
            assert!(says(before, after).is_empty(), "{before:?} to {after:?}");
        }
        for (before, after, told) in [
            ("a", "", "kv: lifted from a"),
            ("c, a,b", "b", "kv: lifted from a, c"),
            ("*", "", "kv: lifted from every map"),
            ("*", "b,a", "kv: lifted from every map but a, b"),
            ("", "a", "kv: set for a"),
            ("a", "*", "kv: set for every map but a"),
        ] {
            assert_eq!(says(before, after), [told], "{before:?} to {after:?}");
        }
        let both = ["kv: lifted from a", "kv: set for b"];
        assert_eq!(says("a", "b"), both);
        assert_eq!(lines("kv", Some(&vars("a")), None), both[..1]);
        assert_eq!(lines("kv", None, None), [""; 0]);
    }

    #[test]
    fn a_version_says_what_it_lifts_and_a_value_what_it_holds() {
        let said = |before, after| lifted(&settings(before), &settings(after));
        assert_eq!(said(Some("b,a"), Some("b")).unwrap(), b"kv: a\n");
        assert_eq!(said(Some("a"), None).unwrap(), b"kv: a\n");
        assert_eq!(said(Some("a"), Some("a,b")), None);
        assert_eq!(said(None, None), None);
        assert!(names("a, b", "b") && names("*", "b"));
        assert!(!names("a, bc", "b") && !names("", "b"));
    }

    #[test]
    fn a_hold_is_lifted_only_where_that_was_asked() {
        let verdict = |before: Option<&str>, after: Option<&str>, lift: &[&str]| {
            let lift = lift.iter().map(|l| (*l).to_owned()).collect();
            check(
                "t/a",
                (&settings(before), &settings(after)),
                |c| c == "kv",
                &lift,
            )
            .map_err(|e| e.to_string())
        };
        for (before, after, lift) in [
            (None, Some("a"), &[][..]),
            (Some("a"), Some("b,a"), &[]),
            (Some("a,b"), Some("*"), &[]),
            // All that the line leaves out, or none of it.
            (Some("a,b"), Some("b"), &["kv"]),
            (Some("a,b"), None, &["kv"]),
            (Some("*"), Some("b"), &["kv"]),
            (Some("a,b"), Some("b"), &["kv/a"]),
            (Some("a,b"), None, &["kv/a", "kv/b"]),
            // The same command again.
            (None, None, &["kv"]),
            (Some("b"), Some("b"), &["kv/a"]),
        ] {
            assert_eq!(
                verdict(before, after, lift),
                Ok(()),
                "{before:?} {after:?} {lift:?}"
            );
        }
        for (before, after, lift, says) in [
            (Some("a,b"), Some("b"), &[][..], "does not name a: "),
            (Some("a,b"), Some(""), &[], "does not name a, b: "),
            (Some("a"), Some("b"), &[], "does not name a: "),
            (Some("a"), None, &[], "--lift-hold kv, or --lift-hold kv/a"),
            (Some("*"), Some("b"), &[], "does not name every map but b: "),
            (Some("a,b,c"), Some("c"), &["kv/a"], "does not name b: "),
            (Some("*"), None, &["kv/a"], "does not name every map: "),
            (
                Some("a"),
                Some("a"),
                &["kv"],
                "still says WASMKEEP_SHARD_HOLD=a: take",
            ),
            (
                Some("a,b"),
                Some("a"),
                &["kv/a"],
                "still says WASMKEEP_SHARD_HOLD=a: take",
            ),
            (
                Some("*"),
                Some("*"),
                &["kv/a"],
                "name instead those that stay held",
            ),
            (Some("a"), None, &["kw"], "does not have"),
        ] {
            let refused = verdict(before, after, lift).unwrap_err();
            assert!(
                refused.contains(says),
                "{before:?} {after:?} {lift:?}: {refused}"
            );
        }
    }

    #[test]
    fn a_map_is_taken_out_of_the_configuration_that_is_kept() {
        for (before, asked, after) in [
            ("a, b", "kv/a", Some("b")),
            ("a", "kv/a", None),
            ("a,b", "kv", None),
            ("a", "kv/b", Some("a")),
            ("*", "kv/a", Some("*")),
            ("a", "other", Some("a")),
        ] {
            let mut config = settings(Some(before)).config;
            lift(&mut config, asked);
            assert_eq!(config, settings(after).config, "{before} {asked}");
        }
    }
}
