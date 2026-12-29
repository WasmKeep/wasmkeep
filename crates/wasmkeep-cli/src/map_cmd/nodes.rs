//! Map-specific decoding and advice over the shared app operator transport.
use super::wire;
pub(super) use crate::app_operator::nodes::{Answers, Asked, Node, WAIT, of_app, say, unread};
use std::time::Instant;
use wasmkeep_server::asks::{Call, Called, Carried};
pub(super) type Said = Result<wire::Answer, String>;

impl Asked<'_> {
    /// A call to the operator of `map`, under `deploy`, and what each node answered: asked
    /// anew while the nodes have not taken that deploy over, for [`WAIT`] at most.
    pub(super) async fn call(
        &self,
        nodes: &[Node],
        deploy: u64,
        map: &str,
        op: &str,
        body: Vec<u8>,
    ) -> anyhow::Result<(Said, Answers)> {
        let call = Call::Map {
            map: map.to_owned(),
            op: op.to_owned(),
            body,
        };
        let until = Instant::now() + WAIT;
        let answered = loop {
            let answered = self
                .ask(nodes, deploy, &[], Some(call.clone()), until)
                .await?;
            let called = answered.values().any(|a| a.called.is_some());
            let later = answered.values().any(|a| a.deploy > deploy);
            if called || later || Instant::now() >= until {
                break answered;
            }
        };
        let said = match answered.values().find_map(|a| a.called.as_ref()) {
            Some(Carried::Sealed(_)) => Err("its answer was left as it came".into()),
            Some(Carried::Plain(Called::Answered(200, body))) => wire::Answer::decode(body)
                .map(|answer| self.filled(answer))
                .ok_or_else(|| "the operator's answer is not one that this version reads".into()),
            Some(Carried::Plain(Called::Answered(status, body))) => {
                let why = String::from_utf8_lossy(body);
                Err(format!("the operator answered {status}: {}", why.trim()))
            }
            Some(Carried::Plain(Called::Failed(why))) => Err(why.clone()),
            None if answered.is_empty() => Err("no node answered".into()),
            None if answered.values().any(|a| a.deploy > deploy) => {
                Err("another version was deployed meanwhile: run this again".into())
            }
            None => Err(format!(
                "no node made the call: none runs deploy {deploy} yet, or the one that took it \
                 stopped"
            )),
        };
        Ok((said, answered))
    }

    fn filled(&self, mut answer: wire::Answer) -> wire::Answer {
        for text in &mut answer.advice {
            *text = text
                .replace("--app TENANT/APP", &format!("--app {}", self.app))
                .replace("--bucket BUCKET", &format!("--bucket {}", self.bucket));
        }
        answer
    }
}
