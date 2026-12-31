use super::*;
use wasmkeep_server::{
    apps::{AppRef, DeployError},
    operator::Step,
};

pub(super) async fn preview(state: &State) -> anyhow::Result<RollbackPlan> {
    let app = AppRef::new(
        state.store.clone(),
        &state.prefix,
        &state.app.0,
        &state.app.1,
    );
    let command = format!(
        "wasmkeep deploy --app {} --bucket BUCKET --rollback",
        app.name()
    );
    app.preview_rollback().await.map_err(|error| match error {
        DeployError::Nothing(reason) => anyhow::anyhow!(reason),
        DeployError::Reopens(classes) => anyhow::anyhow!(
            "This would open access for {}. To proceed deliberately use {command} --allow-reopen.",
            safe(&classes)
        ),
        DeployError::Refused(why) if why.contains("--lift-hold") => {
            anyhow::anyhow!("A sharded map is held. Review {command} --lift-hold CLASS/MAP.")
        }
        _ => anyhow::anyhow!(
            "Cannot preview rollback. Check bucket access and the current and previous versions."
        ),
    })
}

pub(super) fn words(name: &str, plan: &RollbackPlan) -> String {
    let mut lines = vec![format!(
        "Roll back {} from {} (deploy {}) to a new copy of {} (deploy {}).",
        safe(name),
        safe(&plan.current.version),
        plan.current.seq,
        safe(&plan.previous),
        plan.current.seq + 1
    )];
    lines.extend(plan.diff.lines().iter().map(|line| safe(line)));
    if plan.diff.front == Some("removed") {
        lines.push("Any front secrets remain available to a later front.".into());
    }
    lines.join("\n")
}

pub(super) async fn apply(
    state: &State,
    manager: &Manager,
    plan: &RollbackPlan,
) -> anyhow::Result<Value> {
    let (tenant, name) = &state.app;
    let change = manager.record.recording().change(
        &manager.writer,
        &state.prefix,
        Some((tenant, name)),
        crate::Operation::Rollback,
    );
    let app = AppRef::new(manager.writer.clone(), &state.prefix, tenant, name)
        .for_operator(change.clone(), false);
    let result = app.rollback_if(plan).await.map_err(anyhow::Error::from);
    let report = change.finish_deploy(&result).await;
    let replaced = result
        .as_ref()
        .is_err_and(|e| matches!(e.downcast_ref::<DeployError>(), Some(DeployError::Conflict)));
    let message = match result {
        Ok(done) => {
            let mut message = format!(
                "Rolled back {} as {} (deploy {}).",
                app.name(), safe(&done.current.version), done.current.seq
            );
            if report.exit_status(Ok(())).is_err() {
                message.push_str(" Could not save the outcome. Check recorded changes.");
            }
            message
        }
        Err(_) if change.intent_failed() => anyhow::bail!(
            "Cannot record intent. Nothing changed. Only in an emergency use \
             wasmkeep deploy --app {} --bucket BUCKET --rollback --allow-unrecorded.", app.name()
        ),
        Err(_) => match change.switch_step() {
            Some(Step::Switched("superseded")) => "Rollback switched and another deploy replaced it. Check status. Do not repeat the rollback.".into(),
            Some(Step::Switched(_)) => "Rollback switched, but a later check or notification failed. Check status. Do not repeat the rollback.".into(),
            Some(Step::Switching) => anyhow::bail!(
                "Rollback outcome unknown. Check status. Do not repeat the rollback."
            ),
            _ if replaced => anyhow::bail!(
                "Rollback not done. Another deploy came after the preview. Preview again."
            ),
            _ => anyhow::bail!(
                "Rollback not done. Check for a different deploy, writer compatibility and bucket access."
            ),
        },
    };
    Ok(json!({"message":message}))
}
