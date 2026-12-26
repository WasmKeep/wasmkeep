//! A sharded map is checked and repaired after a restore by its operator, a class
//! that has to be there then (ADR 0049, section 9): `deploy` says so when it is not,
//! and when anybody can reach it.
use wasmkeep_server::apps::Diff;

/// The operator's class.
const OPERATOR: &str = "operator";
/// What a component with a map's shards has in it, one with its directory, and the
/// operator: the tables that the first two make, in every SDK that has the classes, and
/// the path of the third. A client in TypeScript can carry the first too, so both are
/// looked for.
const SHARDS: &[u8] = b"IF NOT EXISTS wasmkeep_shard_ranges";
const DIRECTORY: &[u8] = b"IF NOT EXISTS wasmkeep_directory_map";
const CALLS: &[u8] = b"/wasmkeep-map-operator/v1/";

fn has(wasm: &[u8], text: &[u8]) -> bool {
    wasm.windows(text.len()).any(|w| w == text)
}

/// The warning for a version with the classes of a map, and none that repairs it.
pub(crate) fn missing(classes: &[(String, Vec<u8>)]) -> Option<String> {
    let any = |text: &[u8]| classes.iter().any(|(_, wasm)| has(wasm, text));
    if classes.iter().any(|(c, _)| c == OPERATOR) || !any(SHARDS) || !any(DIRECTORY) {
        return None;
    }
    Some(format!(
        "this app has the classes of a sharded map, and no class {OPERATOR}, which checks and \
         repairs a map after a restore. Deploy map-operator.wasm of the release as that class \
         now: in the middle of a restore it is too late to add one"
    ))
}

/// Whether these classes have a map's operator.
pub(crate) fn is_in(classes: &[(String, Vec<u8>)]) -> bool {
    let is = |(c, wasm): &(String, Vec<u8>)| c == OPERATOR && has(wasm, CALLS);
    classes.iter().any(is)
}

/// The warning for a change that leaves the operator open to requests from outside.
pub(crate) fn exposed(diff: &Diff) -> Option<String> {
    let added = diff.added.iter().any(|c| c == OPERATOR);
    let rule = if added {
        diff.added_rule(OPERATOR)
    } else {
        &diff.rules.iter().find(|(c, ..)| c == OPERATOR)?.2
    };
    (rule != "internal").then(|| {
        format!(
            "the access of class {OPERATOR} is {rule}. It refuses requests from outside, but each \
             would create an actor: deploy it with --access {OPERATOR}=internal, or access = \
             \"internal\" in the project file"
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_map_without_an_operator_is_told() {
        let class = |name: &str, text: &[u8]| (name.to_owned(), [b"\0asm", text, b"\0"].concat());
        let (kv, map) = (class("kv", SHARDS), class("maps", DIRECTORY));
        let app = class("app", b"nothing");
        let all = [kv.clone(), map.clone(), app.clone()];
        assert!(missing(&all).is_some_and(|w| w.contains("no class operator")));
        let with = |name: &str| [&all[..], &[class(name, CALLS)]].concat();
        assert_eq!(missing(&with("operator")), None);
        assert!(missing(&with("medic")).is_some());
        // The directory of rooms or of a tree; a client in TypeScript.
        assert_eq!(missing(&[map, app.clone()]), None);
        assert_eq!(missing(&[kv, app]), None);
        // A class of the app's own by that name is another thing.
        assert!(is_in(&with("operator")) && !is_in(&with("medic")));
        assert!(!is_in(&[class("operator", b"nothing")]));
    }

    #[test]
    fn an_operator_that_anybody_reaches_is_told() {
        let added = |rule: Option<&str>| {
            let mut diff = Diff::default();
            diff.added.push("operator".into());
            if let Some(rule) = rule {
                diff.added_rules.insert("operator".into(), rule.into());
            }
            exposed(&diff)
        };
        assert_eq!(added(Some("internal")), None);
        assert!(added(None).is_some_and(|w| w.contains("operator is open")));
        assert!(added(Some("token")).is_some());
        let kept = |after: &str| {
            let mut diff = Diff::default();
            let rule = ("operator".into(), "internal".into(), after.into());
            diff.rules.push(rule);
            exposed(&diff)
        };
        assert!(kept("open").is_some() && kept("internal").is_none());
        assert_eq!(exposed(&Diff::default()), None);
    }
}
