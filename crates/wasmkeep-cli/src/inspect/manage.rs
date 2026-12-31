//! One pending preview per launch. Only the terminal can release a write.
use super::*;
use std::{sync::Mutex, time::Duration};
use tokio::time::Instant;
use wasmkeep_server::apps::RollbackPlan;

mod nodes;
mod rollback;
mod terminal;
pub(super) use terminal::{Prompt, Terminal};

const MINUTE: Duration = Duration::from_secs(60);

pub(super) struct Manager {
    writer: Arc<dyn ObjectStore>,
    record: crate::RecordArgs,
    prompt: Arc<dyn Prompt>,
    launched: Instant,
    last: Mutex<Instant>,
    pending: Mutex<Option<Preview>>,
    watch: Mutex<Option<nodes::Watch>>,
}

impl Manager {
    pub(super) fn new(
        writer: Arc<dyn ObjectStore>,
        record: crate::RecordArgs,
        prompt: Arc<dyn Prompt>,
    ) -> Self {
        let launched = Instant::now();
        Self {
            writer,
            record,
            prompt,
            launched,
            last: Mutex::new(launched),
            pending: Mutex::new(None),
            watch: Mutex::new(None),
        }
    }

    pub(super) fn launch_active(&self) -> bool {
        self.launched.elapsed() < MINUTE
    }

    pub(super) fn check_session(&self) -> anyhow::Result<()> {
        let last = self
            .last
            .lock()
            .map_err(|_| anyhow::anyhow!("Session unavailable"))?;
        ensure!(
            last.elapsed() < 10 * MINUTE,
            "Session expired. Restart the inspector."
        );
        Ok(())
    }

    pub(super) fn activity(&self) {
        if let Ok(mut last) = self.last.lock() {
            *last = Instant::now();
        }
    }

    fn replace(&self, next: Option<Preview>) -> anyhow::Result<Option<Preview>> {
        let mut slot = self
            .pending
            .lock()
            .map_err(|_| anyhow::anyhow!("Preview unavailable"))?;
        Ok(std::mem::replace(&mut *slot, next))
    }
}

struct Preview {
    id: Token,
    issued: Instant,
    action: Action,
    words: String,
    name: String,
    plan: Plan,
}

enum Plan {
    Node(nodes::Plan),
    Rollback(Box<RollbackPlan>),
}

#[derive(PartialEq)]
enum Action {
    Node { id: String, drain: bool },
    Rollback,
}

impl Action {
    fn parse(input: &Value, confirm: bool) -> anyhow::Result<Self> {
        let fields = input.as_object().context("Expected an action")?;
        let action = match input["action"].as_str() {
            Some("rollback") => Self::Rollback,
            Some(op @ ("drain" | "undrain")) => Self::Node {
                id: input["node"].as_str().context("Missing node")?.to_owned(),
                drain: op == "drain",
            },
            _ => anyhow::bail!("Unknown action"),
        };
        let count = 1 + usize::from(matches!(action, Self::Node { .. })) + usize::from(confirm);
        ensure!(
            fields.len() == count && (!confirm || input["id"].is_string()),
            "Unexpected fields"
        );
        Ok(action)
    }
}

// Keep the page and the terminal identical, including invisible formatting.
pub(super) fn safe(value: &str) -> String {
    value.chars().flat_map(char::escape_default).collect()
}

pub(super) async fn request(
    state: Arc<State>,
    input: Value,
    confirm: bool,
    permit: tokio::sync::OwnedSemaphorePermit,
) -> anyhow::Result<Value> {
    let manager = state.manage.as_ref().context("Management disabled")?;
    let action = Action::parse(&input, confirm)?;
    let pending = manager.replace(None)?;
    if !confirm {
        let (name, words, plan) = match &action {
            Action::Node { id, drain } => {
                let node = nodes::read(&state, id, *drain, None).await?;
                (id.clone(), node.words(*drain), Plan::Node(node))
            }
            Action::Rollback => {
                let plan = rollback::preview(&state).await?;
                let name = format!("{}/{}", state.app.0, state.app.1);
                let words = rollback::words(&name, &plan);
                (name, words, Plan::Rollback(Box::new(plan)))
            }
        };
        let operator = manager.record.inspector_operator()?;
        let words = format!("{words}\nOperator: {}", safe(&operator));
        let id = Token::new()?;
        let reply = json!({"words":words,"id":id.0});
        manager.check_session()?;
        manager.activity();
        manager.replace(Some(Preview {
            id,
            issued: Instant::now(),
            action,
            words,
            name,
            plan,
        }))?;
        return Ok(reply);
    }
    let preview = pending.context("Preview missing or already used")?;
    ensure!(
        preview.id.accepts(input["id"].as_str())
            && preview.action == action
            && preview.issued.elapsed() < MINUTE,
        "Invalid or expired preview. Nothing changed."
    );
    manager.activity();
    let started = Instant::now();
    let answer = tokio::time::timeout(MINUTE, manager.prompt.read(&preview.words, &preview.name))
        .await
        .context("No answer in 60 seconds. Nothing changed.")?;
    ensure!(
        started.elapsed() < MINUTE,
        "No answer in 60 seconds. Nothing changed."
    );
    ensure!(
        answer
            .as_deref()
            .and_then(|s| s.strip_suffix("\r\n").or_else(|| s.strip_suffix('\n')))
            == Some(preview.name.as_str()),
        "Confirmation cancelled. Nothing changed."
    );
    // A disconnected browser must not cancel the outcome write or release
    // the semaphore halfway through the switch.
    tokio::spawn(async move {
        let _permit = permit;
        let manager = state.manage.as_ref().context("Management disabled")?;
        match (action, preview.plan) {
            (Action::Node { drain, .. }, Plan::Node(plan)) => {
                nodes::apply(&state, manager, plan, drain).await
            }
            (Action::Rollback, Plan::Rollback(plan)) => {
                rollback::apply(&state, manager, &plan).await
            }
            _ => anyhow::bail!("Invalid action"),
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("Outcome unknown. Check status before acting."))?
}
