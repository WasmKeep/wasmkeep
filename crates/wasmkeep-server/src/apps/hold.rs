//! The hold of a sharded map (ADR 0049, section 9) is a value of its shard
//! class's configuration. While it is set, a repair may be between two steps, with
//! two shards that would serve one range: a deploy lifts it on purpose, never by
//! leaving it out.
use std::collections::{BTreeMap, BTreeSet};

use super::{DeployError, Settings};
use crate::env::Vars;

/// The configuration value, as the SDKs read it.
const HOLD: &str = "WASMKEEP_SHARD_HOLD";

/// The maps that these values hold, as they name them.
fn holds(vars: Option<&Vars>) -> Option<&str> {
    let maps = vars?.get(HOLD)?.trim();
    (!maps.is_empty()).then_some(maps)
}

/// Takes the hold out of the configuration that a deploy with flags keeps for a
/// class.
pub(super) fn lift(config: &mut BTreeMap<String, Vars>, class: &str) {
    if let Some(vars) = config.get_mut(class) {
        vars.remove(HOLD);
        if vars.is_empty() {
            config.remove(class);
        }
    }
}

/// Refuses a next version that lifts a hold which nobody asked to lift. One that
/// names the value, for other maps or for none, says what it wants.
pub(super) fn check(
    app: &str,
    (before, after): (&Settings, &Settings),
    known: impl Fn(&str) -> bool,
    lift: &BTreeSet<String>,
) -> Result<(), DeployError> {
    for class in lift {
        if !known(class) {
            return Err(DeployError::Invalid(
                class.clone(),
                "--lift-hold for a class that this app does not have".into(),
            ));
        }
        if let Some(maps) = holds(after.config.get(class)) {
            return Err(DeployError::Refused(format!(
                "{app}: --lift-hold {class}, but the configuration to deploy for it still says \
                 {HOLD}={maps}: take that line out. Nothing was written"
            )));
        }
    }
    for (class, vars) in &before.config {
        let named = after
            .config
            .get(class)
            .is_some_and(|v| v.contains_key(HOLD));
        let Some(maps) = holds(Some(vars)).filter(|_| !named && !lift.contains(class)) else {
            continue;
        };
        return Err(DeployError::Refused(format!(
            "{app}: class {class} holds the sharded maps {maps} ({HOLD}), and what is to be \
             deployed does not name that: their shards would take writes again, also in the \
             middle of a repair. Nothing was written. To keep the hold, put {HOLD}={maps} into \
             the class's configuration (the file that `config` names in the project file, or \
             --config {class}=FILE). To lift it on purpose, once `check` of the map is clean: \
             --lift-hold {class}"
        )));
    }
    Ok(())
}
