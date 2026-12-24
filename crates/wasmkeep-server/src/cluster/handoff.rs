//! Messages that hand an alarm or an actor to another node (ADR 0014,
//! ADR 0017).

use super::*;

/// The body of an alarm hand-off: its due time.
pub(crate) fn alarm_handoff_body(tenant: &str, at: u64) -> String {
    format!("wasmkeep-alarm 1\n{tenant}\n{at}\n")
}

/// The tenant and due time in an alarm hand-off's body.
pub(crate) fn parse_alarm_handoff(body: &[u8]) -> Option<(String, u64)> {
    let text = std::str::from_utf8(body).ok()?;
    let mut lines = text.lines();
    (lines.next()? == "wasmkeep-alarm 1").then_some(())?;
    let tenant = lines.next()?.to_owned();
    let at = lines.next()?.parse().ok()?;
    lines.next().is_none().then_some((tenant, at))
}

/// What a take call got (ADR 0017).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TakeAnswer {
    /// The node holds the actor now.
    Held,
    /// Another node holds it (the acquire lost): its id.
    HeldBy(String),
    /// No such actor (never created, or a class the node does not serve).
    NoSuchActor,
    /// Refused (another tenant), any other answer, or the call failed: no
    /// answer in time, no connection, the node no longer trusted. Not a
    /// handshake the node refused: see [`Self::Unavailable`].
    Failed(String),
    /// The node answered `503` (draining, secrets blocked, an acquisition
    /// or a restore that cannot finish now, a signature to make again), or
    /// refused this node's certificate at the handshake (it does not see
    /// this node's heartbeat live yet) so never read the take, to every
    /// try for [`TAKE_RETRY_FOR`]: it is alive and not ready, so it is not
    /// suspected; the rebalance and cold sockets back it off (ADR 0040,
    /// section 14, amendments of 2026-11-28 and 2026-12-15).
    Unavailable(String),
}

/// Why a take can be sent again.
pub(super) enum TakeRetry {
    HandshakeRefused,
    ServiceUnavailable,
}

/// How long a take may take (a restore can take a few seconds), its tries
/// after a `503` or a refused handshake included.
pub(super) const TAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// The pause before a take answered `503`, or refused at the handshake, is
/// sent again.
pub(super) const TAKE_RETRY_PAUSE: Duration = Duration::from_millis(250);
/// How long a take answered `503`, or refused at the handshake, is sent
/// again: a moment's refusal (a restore queued, a signature made before
/// the start, a heartbeat of this node's not yet read by a node that just
/// restarted) passes within it, and a node that refuses for longer
/// (draining, secrets blocked) costs its callers two seconds, not the
/// take's ten.
pub(super) const TAKE_RETRY_FOR: Duration = Duration::from_secs(2);

/// What a node says to a take it made good, and to an alarm it armed: the
/// same bytes in every version. The sender believes nothing else
/// ([`NodeAnswer`]).
pub(crate) const TAKE_HELD: &str = "held\n";
pub(crate) const ALARM_ARMED: &str = "armed\n";

/// The answer to a take or an alarm hand-off, read whole: the sender lets go
/// of the actor, or of its alarm, only on the node's own word (issue #484,
/// item 2).
pub(super) struct NodeAnswer {
    pub(super) status: StatusCode,
    pub(super) headers: hyper::HeaderMap,
    /// An actor answered, not the node: the host marks each answer of a guest
    /// with [`SERVED_BY`], over any the guest set.
    pub(super) by_actor: bool,
    /// The body; empty when it is longer than any a node writes here, or cut.
    pub(super) said: bytes::Bytes,
}

impl NodeAnswer {
    /// The longest answer read: a node's are one short line.
    const MAX: usize = 1_024;

    pub(super) async fn read(response: Response<HyperOutgoingBody>) -> Self {
        let (head, body) = response.into_parts();
        let said = http_body_util::Limited::new(body, Self::MAX)
            .collect()
            .await
            .map(http_body_util::Collected::to_bytes)
            .unwrap_or_default();
        Self {
            status: head.status,
            by_actor: head.headers.contains_key(SERVED_BY),
            headers: head.headers,
            said,
        }
    }

    /// Why the answer counts as none.
    pub(super) fn not_the_nodes(&self, peer: &str) -> String {
        let why = if self.by_actor {
            "an actor gave that answer, not the node"
        } else {
            "without a node's confirmation"
        };
        format!("node {peer} answered {}: {why}", self.status)
    }
}

/// The body of a take call.
pub(crate) fn take_body(tenant: &str) -> String {
    format!("wasmkeep-take 1\n{tenant}\n")
}

/// The tenant in a take call's body.
pub(crate) fn parse_take(body: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(body).ok()?;
    let mut lines = text.lines();
    (lines.next()? == "wasmkeep-take 1").then_some(())?;
    let tenant = lines.next()?.to_owned();
    lines.next().is_none().then_some(tenant)
}

/// Why an alarm hand-off did not go through.
#[derive(Debug)]
pub(crate) enum HandOffError {
    /// The peer does not serve this actor (403, 404).
    Refused(String),
    /// The peer is down, unreachable, slow, or draining itself.
    Failed(String),
    /// The peer fires no alarms (`--no-alarms`): healthy, and to be left
    /// out of alarm hand-offs.
    NoAlarms(String),
}

impl std::fmt::Display for HandOffError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(m) | Self::Failed(m) | Self::NoAlarms(m) => f.write_str(m),
        }
    }
}

/// How long an alarm hand-off may take.
pub(super) const HAND_OFF_TIMEOUT: Duration = Duration::from_secs(2);
