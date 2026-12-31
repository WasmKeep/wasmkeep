//! `wasmkeep serve --project`: a project file (ADR 0026) served on one node
//! without a bucket. The app is what the file says, under its own name. Its data
//! is on this machine alone, and a start with a cluster refuses its directory
//! (`wasmkeep_server::data_home`).
//! Nothing is built or watched, and the file's `[dev]` section is
//! `wasmkeep dev`'s alone. What one node without a bucket cannot do is
//! refused at start, not ignored.

use std::path::{Path, PathBuf};

use anyhow::Context as _;
use wasmkeep_server::ActorConfig;
use wasmkeep_server::apps::Writes;
use wasmtime::component::Component;

use crate::{dev_project, project};
use project::Project;

/// The file `--project` names, refused if it asks for what this mode does
/// not do.
pub(crate) fn read(path: &Path) -> anyhow::Result<Project> {
    let project = project::discover(Some(path), false, false)?
        .with_context(|| format!("no project file at {}", path.display()))?;
    check(&project)?;
    for note in notes(&project) {
        tracing::info!("{note}");
    }
    for warning in warnings(&project) {
        tracing::warn!("{warning}");
    }
    Ok(project)
}

/// What the file asks for and a node without a bucket cannot give.
fn check(project: &Project) -> anyhow::Result<()> {
    let file = project.path.display();
    for (name, class) in &project.classes {
        anyhow::ensure!(
            class.expire_after_idle.is_none(),
            "{file}: class {name} has expire-after-idle, which needs a bucket: without one, \
             no idle actor would ever be deleted. Remove the key and delete old data in the \
             class (an alarm can), or serve the app with --app and --bucket"
        );
        anyhow::ensure!(
            class.writes != Writes::PeerHeld,
            "{file}: class {name} has writes = \"peer-held\", which needs a second node to hold \
             each write. Remove the key (a durable write is then on this machine's disk), or \
             serve the app with --app and --bucket"
        );
    }
    Ok(())
}

/// What the file says that changes nothing on one node, said once.
fn notes(project: &Project) -> Vec<String> {
    let mut notes = Vec::new();
    for (name, class) in &project.classes {
        if matches!(class.writes, Writes::Batched | Writes::Gated) {
            notes.push(format!(
                "class {name}: writes = \"{}\" changes nothing without a bucket",
                class.writes.as_str()
            ));
        }
        if class.apart.is_some() || class.spread.is_some() {
            notes.push(format!(
                "class {name}: apart-from and spread place actors on several nodes: \
                 they change nothing on one"
            ));
        }
    }
    if project.dev.env.exists() {
        notes.push(format!(
            "{} is for `wasmkeep dev` and is not read: give values with --env and --front-env",
            project.dev.env.display()
        ));
    }
    notes
}

/// What the file asks for that somebody may count on, and that does not happen here.
fn warnings(project: &Project) -> Vec<String> {
    let mut warnings = Vec::new();
    if project.encrypt {
        warnings.push(
            "[app] encrypt = true changes nothing without a bucket: the data on this machine's \
             disk is not encrypted"
                .to_owned(),
        );
    }
    if !project.jobs.is_empty() {
        let jobs: Vec<_> = project.jobs.keys().map(String::as_str).collect();
        warnings.push(format!(
            "scheduled jobs do not run without a bucket: {}. Deploy the app to run them",
            jobs.join(", ")
        ));
    }
    warnings
}

/// Sets `config` to run the project as a deployed version runs: its name,
/// front, configuration, rules, required names, limits, connections and
/// assets. Returns its classes, compiled. `never` are files that hold
/// secrets: never served as assets.
pub(crate) fn configure(
    project: &Project,
    config: &mut ActorConfig,
    never: &[PathBuf],
    compile: impl Fn(&[u8]) -> anyhow::Result<Component>,
) -> anyhow::Result<Vec<(String, Component, Vec<u8>)>> {
    let missing: Vec<String> = project::items(project)
        .into_iter()
        .filter(|(_, item)| !item.component.exists())
        .map(|(what, item)| format!("{what}: {}", item.component.display()))
        .collect();
    anyhow::ensure!(
        missing.is_empty(),
        "not built: {}. `serve --project` runs no build: build the project first (`wasmkeep \
         dev` does, or run each `build` of {}) and copy the components with the file",
        missing.join(", "),
        project.path.display()
    );
    let loaded = dev_project::load(project, compile)?;
    config.tenant.clone_from(&project.tenant);
    config.app.clone_from(&project.name);
    config.front = loaded.front;
    config.config = loaded.config;
    config.access = dev_project::rules(project)?;
    config.requires = dev_project::requires(project);
    config.batched = dev_project::batched(project);
    config.limits.clone_from(&project.limits);
    config.connections.clone_from(&project.connections);
    if let Some(assets) = &project.assets {
        let local = wasmkeep_server::assets::Local::new(&assets.dir, assets.rules.clone())
            .with_context(|| format!("[assets] dir {}", assets.dir.display()))?;
        let never: Vec<&Path> = project::never_published(project)
            .into_iter()
            .chain(never.iter().map(PathBuf::as_path))
            .collect();
        let scan = dev_project::dev_scan(&local, &assets.rules, &never)?;
        scan.log();
        local.replace(scan.bundle.index);
        config.local_assets = Some(local);
    }
    tracing::info!(
        app = %format!("{}/{}", project.tenant, project.name),
        file = %project.path.display(),
        "serving the project file"
    );
    for (name, class) in &project.classes {
        tracing::info!(class = %name, access = %class.access, "serving a class");
    }
    Ok(loaded.classes)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::*;

    fn parse(class: &str) -> Project {
        let text = format!(
            "[app]\ntenant = \"acme\"\nname = \"shop\"\n[classes.other]\ncomponent = \
             \"o.wasm\"\n[classes.c]\ncomponent = \"c.wasm\"\n{class}\n"
        );
        project::parse(&text, Path::new("/p/wasmkeep.toml")).unwrap()
    }

    #[test]
    fn what_one_node_cannot_do_is_refused_and_named() {
        for (key, word) in [
            ("expire-after-idle = \"7d\"", "expire-after-idle"),
            ("writes = \"peer-held\"", "peer-held"),
        ] {
            let why = check(&parse(key)).unwrap_err().to_string();
            assert!(why.contains("class c") && why.contains(word), "{why}");
        }
    }

    #[test]
    fn what_changes_nothing_is_said_once() {
        for (key, word) in [
            ("writes = \"batched\"", "batched"),
            ("apart-from = \"other\"", "apart-from"),
            ("spread = true", "spread"),
        ] {
            let project = parse(key);
            check(&project).unwrap();
            let notes = notes(&project);
            assert_eq!(notes.len(), 1, "{notes:?}");
            assert!(notes[0].contains(word), "{notes:?}");
        }
        let text = r#"
[app]
tenant = "acme"
name = "shop"
encrypt = true
[classes.reports]
component = "r.wasm"
access = "internal"
[jobs.nightly]
cron = "0 3 * * *"
actor = "reports/main"
path = "/daily"
"#;
        let project = project::parse(text, Path::new("/p/wasmkeep.toml")).unwrap();
        check(&project).unwrap();
        let said = warnings(&project).join("\n");
        assert!(said.contains("not encrypted"), "{said}");
        assert!(said.contains("nightly"), "{said}");
        let plain = parse("access = \"open\"\nwrites = \"strict\"");
        check(&plain).unwrap();
        assert!(notes(&plain).is_empty() && warnings(&plain).is_empty());
    }
}
