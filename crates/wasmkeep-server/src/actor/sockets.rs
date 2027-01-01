//! WebSocket events: opening, messages and closing, and the task that
//! runs one connection.

use super::*;
use wasmkeep_runtime::WaitClass;

/// Why the host did not run `on-websocket-open` (logged, not shown to the
/// client).
pub(super) enum OpenFailure {
    /// The actor left this node after the upgrade found it here.
    Moved(String),
    /// This node could not run the event now: the bucket or the lease, a
    /// restore, an activation cut short, a value not set yet. A retry may
    /// pass, here or on another node.
    NotNow(String),
    /// `on-websocket-open` ran and accepted the socket under a gated hold,
    /// and what it wrote is not known to be in the bucket (ADR 0067): the
    /// client is refused, and the actor is told of the socket's end.
    Unsaved(String),
    /// The guest trapped or ran past its wall clock, or the actor may not be
    /// opened (deleted, internal, its class gone) since the upgrade's check.
    Failed(String),
}

impl From<String> for OpenFailure {
    fn from(why: String) -> Self {
        Self::Failed(why)
    }
}

impl From<&str> for OpenFailure {
    fn from(why: &str) -> Self {
        Self::Failed(why.to_owned())
    }
}

impl ActorState {
    /// `on-websocket-open`: whether to keep connection `conn`.
    /// `Err` is a host failure; `Ok` carries the guest's own decision.
    pub(super) async fn ws_open(
        &mut self,
        conn: u64,
        path: String,
        opener: Opener,
    ) -> Result<Result<(), String>, OpenFailure> {
        let mut trace = crate::traces::Span::child("event");
        if trace.recording() {
            trace.attribute("tenant", self.address.tenant().to_owned());
            trace.attribute("app", self.app_name.to_string());
            if let Some(cluster) = &self.cluster {
                trace.attribute("node", cluster.node_id.clone());
            }
            trace.attribute("class", self.address.class().to_owned());
            trace.attribute("actor", self.address.name().to_owned());
            trace.attribute("kind", "socket_open");
            trace.attribute("woken", self.live.is_none());
            trace.attribute(
                "mailbox_wait_seconds",
                self.timing
                    .mailbox_wait_nanos
                    .load(std::sync::atomic::Ordering::Relaxed) as f64
                    / 1e9,
            );
            trace.attribute("outcome", "not_run");
        }
        trace
            .run(async {
                self.chain = Arc::from(Vec::new());
                // A socket from outside: under `existing` the actor must exist,
                // checked in this event (it may have been deleted since the
                // upgrade's check), with the rules of the class it takes. One the
                // front handed over is inside (ADR 0027).
                match self.admit(opener == Opener::Outside).await? {
                    Admitted::Yes => {}
                    Admitted::Missing => return Err("no such actor".into()),
                    Admitted::Unavailable(why) => return Err(OpenFailure::NotNow(why)),
                    Admitted::Forbidden => return Err("not reachable from outside".into()),
                    Admitted::Unconfigured(name) => {
                        return Err(OpenFailure::NotNow(format!("{name} is not set")));
                    }
                }
                match self.ensure_owner().await {
                    Ok(()) => {}
                    // Rare: a move, or a drain's hand-over, took the actor
                    // away between the upgrade's check and now. The client
                    // reconnects, and its upgrade goes to the new owner.
                    Err(OwnershipError::NotOwner { owner, .. }) => {
                        return Err(OpenFailure::Moved(format!("actor runs on node {owner}")));
                    }
                    Err(OwnershipError::Elsewhere { peer }) => {
                        return Err(OpenFailure::Moved(format!("actor moves to node {peer}")));
                    }
                    Err(
                        OwnershipError::Unavailable(e)
                        | OwnershipError::Refused(e)
                        | OwnershipError::Broken(e),
                    ) => {
                        return Err(OpenFailure::NotNow(format!("lease: {e}")));
                    }
                }
                if let Err(e) = self.ensure_ready().await {
                    // What a start function or `on-init` said waits for what
                    // it read and wrote, under a gated hold (ADR 0067), and
                    // is not told if the bucket does not get that.
                    if let Some(GuestRan { gate, .. }) = self.guest_ran.take()
                        && let Err(why) = self.wait_at_gate(&gate, gate.position()).await
                    {
                        return Err(OpenFailure::NotNow(format!(
                            "the actor did not start, and what it wrote is not durable ({why})"
                        )));
                    }
                    return Err(OpenFailure::NotNow(e));
                }
                self.install_call_context().await;
                // The gate of the hold that the event runs under, if it is
                // gated: what the event says is told behind it.
                let gate = self.held.as_ref().and_then(Held::gate);
                let live = self.live.as_mut().ok_or("actor not ready")?;
                live.start_event("websocket", self.limits.wall);
                // During its own open event the guest may send to the new socket
                // and sees it in `connections`; no other event does until accepted.
                live.store.data_mut().opening = Some(conn);
                let run = limit(
                    live.ends,
                    live.waits(),
                    self.held.as_ref(),
                    live.core
                        .call_on_websocket_open(&mut live.store, conn, &path),
                )
                .await;
                if let Some(live) = self.live.as_mut() {
                    live.store.data_mut().opening = None;
                }
                let trapped = !matches!(run, Ok(Ok(_)));
                // Accepted in this same event, so the very next event (a message
                // already queued behind it) sees the socket.
                if matches!(run, Ok(Ok(Ok(())))) {
                    self.sockets.accept(conn);
                }
                self.finish_event(trapped).await;
                // ADR 0067, section 2: whether the socket is accepted, and
                // a refusal's words, leave the actor. Under a gated hold
                // the bucket has what the event wrote before the client
                // is told, and the actor waits here for that. What it
                // sent to the socket meanwhile waits in the socket's
                // queue.
                if let Some(gate) = gate
                    && let Err(why) = self.wait_at_gate(&gate, gate.position()).await
                {
                    let why =
                        format!("on-websocket-open ran, and what it wrote is not durable ({why})");
                    // The guest saw a good open: it is owed the socket's end.
                    return Err(if matches!(run, Ok(Ok(Ok(())))) {
                        OpenFailure::Unsaved(why)
                    } else {
                        OpenFailure::NotNow(why)
                    });
                }
                match run {
                    Ok(Ok(accepted)) => Ok(accepted),
                    Ok(Err(trap)) => {
                        super::state::log_table_full(
                            &self.app_name,
                            &self.address,
                            "websocket",
                            &trap,
                        );
                        Err(format!("on-websocket-open trapped: {trap:#}").into())
                    }
                    Err(cut) => {
                        let why = format!("on-websocket-open {cut}");
                        Err(match cut {
                            super::host::Cut::Wall(_) => OpenFailure::Failed(why),
                            // Its lease, its uploads or the node ended, not
                            // the guest's doing.
                            super::host::Cut::Lease
                            | super::host::Cut::Replica
                            | super::host::Cut::Stop => OpenFailure::NotNow(why),
                        })
                    }
                }
            })
            .await
    }

    /// `on-websocket-message`.
    pub(super) async fn ws_message(&mut self, conn: u64, msg: WsMessageWit) {
        let mut trace = crate::traces::Span::child("event");
        if trace.recording() {
            trace.attribute("tenant", self.address.tenant().to_owned());
            trace.attribute("app", self.app_name.to_string());
            if let Some(cluster) = &self.cluster {
                trace.attribute("node", cluster.node_id.clone());
            }
            trace.attribute("class", self.address.class().to_owned());
            trace.attribute("actor", self.address.name().to_owned());
            trace.attribute("kind", "socket_message");
            trace.attribute("woken", self.live.is_none());
            trace.attribute(
                "mailbox_wait_seconds",
                self.timing
                    .mailbox_wait_nanos
                    .load(std::sync::atomic::Ordering::Relaxed) as f64
                    / 1e9,
            );
            trace.attribute("outcome", "not_run");
        }
        trace
            .run(async {
                // Closed by the server since the frame was read: not delivered (nor
                // may it wake the actor or claim it).
                if !self.sockets.is_open(&self.address, conn) {
                    return;
                }
                if !self.ws_prepare(conn).await {
                    return;
                }
                let Some(live) = self.live.as_mut() else {
                    return;
                };
                let run = limit(
                    live.ends,
                    live.waits(),
                    self.held.as_ref(),
                    live.core
                        .call_on_websocket_message(&mut live.store, conn, &msg),
                )
                .await;
                if let Ok(Err(trap)) = &run {
                    super::state::log_table_full(&self.app_name, &self.address, "websocket", trap);
                }
                self.ws_done(matches!(run, Ok(Ok(())))).await;
            })
            .await
    }

    /// `on-websocket-close`.
    pub(super) async fn ws_close(&mut self, conn: u64, code: u16, reason: String) {
        let mut trace = crate::traces::Span::child("event");
        if trace.recording() {
            trace.attribute("tenant", self.address.tenant().to_owned());
            trace.attribute("app", self.app_name.to_string());
            if let Some(cluster) = &self.cluster {
                trace.attribute("node", cluster.node_id.clone());
            }
            trace.attribute("class", self.address.class().to_owned());
            trace.attribute("actor", self.address.name().to_owned());
            trace.attribute("kind", "socket_close");
            trace.attribute("woken", self.live.is_none());
            trace.attribute(
                "mailbox_wait_seconds",
                self.timing
                    .mailbox_wait_nanos
                    .load(std::sync::atomic::Ordering::Relaxed) as f64
                    / 1e9,
            );
            trace.attribute("outcome", "not_run");
        }
        trace
            .run(async {
                // Closed by its actor's delete: the actor stays deleted.
                if self.sockets.deleted(conn) {
                    return;
                }
                if !self.ws_prepare(conn).await {
                    return;
                }
                let Some(live) = self.live.as_mut() else {
                    return;
                };
                let run = limit(
                    live.ends,
                    live.waits(),
                    self.held.as_ref(),
                    live.core
                        .call_on_websocket_close(&mut live.store, conn, code, &reason),
                )
                .await;
                if let Ok(Err(trap)) = &run {
                    super::state::log_table_full(&self.app_name, &self.address, "websocket", trap);
                }
                self.ws_done(matches!(run, Ok(Ok(())))).await;
            })
            .await
    }

    /// Readies the instance for a WebSocket event; false if it cannot run.
    pub(super) async fn ws_prepare(&mut self, conn: u64) -> bool {
        self.chain = Arc::from(Vec::new());
        // A socket event never creates an actor of an `existing` class: one
        // deleted under an open socket stays deleted. A class a deploy made
        // internal closes its outside sockets (ADR 0013); the front's stay,
        // by the mark the host keeps with each socket (ADR 0027).
        let admitted = match self.sockets.opener(conn) {
            Opener::Outside => self.admit(true).await,
            Opener::Front => self.admit_socket_event().await,
        };
        match admitted {
            Ok(Admitted::Yes) => {}
            Ok(Admitted::Unconfigured(_)) => {
                self.sockets.close(
                    &self.address,
                    conn,
                    1011,
                    "a required value is not set".into(),
                );
                return false;
            }
            Ok(Admitted::Forbidden) => {
                self.sockets.close(
                    &self.address,
                    conn,
                    1008,
                    "not reachable from outside".into(),
                );
                return false;
            }
            // Whether it exists could not be told now: reconnect later.
            Ok(Admitted::Unavailable(_)) => {
                self.sockets.close(
                    &self.address,
                    conn,
                    1012,
                    "actor unavailable; reconnect".into(),
                );
                return false;
            }
            Err(e) if e.starts_with(CLASS_GONE) => {
                self.sockets.close(
                    &self.address,
                    conn,
                    1012,
                    "actor unavailable; reconnect".into(),
                );
                return false;
            }
            Ok(Admitted::Missing) | Err(_) => {
                self.sockets
                    .close(&self.address, conn, 1000, "no such actor".into());
                return false;
            }
        }
        // A socket on an actor this node no longer holds in memory (it
        // hibernated with the socket open): on a draining node that closes
        // it, and the client's reconnect goes to the peer (ADR 0014).
        if let Err(e) = self.ensure_owner().await {
            crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = ?e, "websocket event: no longer the owner");
            match e {
                // Another node owns the actor, or this draining node sends
                // it to a peer: every socket of the actor here is on the
                // wrong node, not only this one. Close them all, so a
                // client that only listens reconnects too instead of
                // missing every broadcast.
                OwnershipError::NotOwner { .. } | OwnershipError::Elsewhere { .. } => {
                    let closed =
                        self.sockets
                            .close_owner(&self.address, 1012, "actor moved; reconnect");
                    crate::metrics::owner_closes("event", closed);
                }
                // Not now (the bucket, a write without an answer): this
                // socket reconnects; the others try on their next frame.
                OwnershipError::Unavailable(_)
                | OwnershipError::Refused(_)
                | OwnershipError::Broken(_) => {
                    self.sockets
                        .close(&self.address, conn, 1012, "actor moved; reconnect".into());
                }
            }
            return false;
        }
        if let Err(e) = self.ensure_ready().await {
            // Close rather than drop the message silently: the client
            // reconnects, and is answered (or refused) like a new socket.
            crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), error = %e, "websocket event: actor not ready");
            self.sockets.close(
                &self.address,
                conn,
                1012,
                "actor unavailable; reconnect".into(),
            );
            return false;
        }
        self.install_call_context().await;
        match self.live.as_mut() {
            Some(live) => {
                live.start_event("websocket", self.limits.wall);
                true
            }
            None => false,
        }
    }

    pub(super) async fn ws_done(&mut self, ok: bool) {
        if !ok {
            crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&self.address), "websocket event trapped; instance discarded");
        }
        self.finish_event(!ok).await;
    }
}

/// Close reasons are limited to 123 bytes by the protocol.
pub(super) fn truncate_reason(mut reason: String) -> String {
    if reason.len() > 123 {
        let mut cut = 123;
        while !reason.is_char_boundary(cut) {
            cut -= 1;
        }
        reason.truncate(cut);
    }
    reason
}

/// Removes an actor slot even if its owning task is cancelled.
struct Registration {
    sockets: Arc<Sockets>,
    id: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.sockets.remove(self.id);
    }
}

/// Cancels the separately spawned writer if the reader is aborted or panics.
struct CancelWriter(tokio::task::AbortHandle);

impl Drop for CancelWriter {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A socket registered with its actor and past `on-websocket-open`, whose
/// stream does not exist yet (the upgrade answers 101 after this).
pub(super) struct Accepted {
    registration: Arc<Registration>,
    address: ActorAddress,
    id: u64,
    outgoing: crate::websocket::OutgoingQueue,
    queued: Arc<crate::socket_limits::QueuedBytes>,
    closing: Arc<tokio::sync::Notify>,
    /// The close to send instead of serving it: the guest refused it, or
    /// the open event failed.
    refusal: Option<(u16, String)>,
    /// The refusal is the guest's own (`on-websocket-open` returned an
    /// error), not the host's.
    by_guest: bool,
}

/// Why a socket was refused before its 101, for a hand-off's HTTP answer
/// (ADR 0027).
pub(super) enum Refused {
    /// `on-websocket-open` returned this error.
    Guest(String),
    /// The actor had no capacity for the event.
    Busy,
    /// The host could not run the event.
    Failed,
}

impl Accepted {
    /// Why it was refused, if it was.
    pub(super) fn refused(&self) -> Option<Refused> {
        let (code, reason) = self.refusal.as_ref()?;
        Some(if self.by_guest {
            Refused::Guest(reason.clone())
        } else if *code == 1013 {
            Refused::Busy
        } else {
            Refused::Failed
        })
    }
}

impl ServiceInner {
    /// Registers a socket and runs `on-websocket-open`, before the upgrade
    /// answers 101, as a Durable Object accepts a socket before answering:
    /// an event the actor runs after the client sees 101 (a broadcast, say)
    /// sees the socket, and what it sends waits in the socket's queue for
    /// the stream. `Err`, the slot freed, when the client may try again: the
    /// actor or the node has too many sockets, the actor is leaving this node
    /// or left it since the upgrade found it here (ADR 0040, section 14,
    /// amendment of 2026-12-23), or the node cannot run the event now.
    pub(super) async fn accept_socket(
        &self,
        address: ActorAddress,
        path: String,
        opener: Opener,
        share: Option<Arc<dyn crate::socket_limits::ShareCharge>>,
        client: Option<std::net::IpAddr>,
    ) -> Result<Accepted, crate::websocket::OpenError> {
        #[cfg(feature = "test-hooks")]
        self.rebalance.open_gate().await;
        let opened = {
            // Serialize registration with the validated restore gate. An
            // upgrade may have passed its early check before preflight ended.
            let restoring = self.restoring.lock().unwrap_or_else(|p| p.into_inner());
            if restoring.contains_key(&address) {
                return Err(crate::websocket::OpenError::RestorePending);
            }
            // And with the closing mark: an upgrade that passed its early
            // check just before a move marked the actor is refused here,
            // or registered before the move closes the sockets. Still
            // pending then, it is not among the first it closes: the move
            // waits while the actor has a socket reserved, and closes it
            // once accepted (`moving::close_sockets_and_wait`).
            self.rebalance.open_unless_closing(&address, || {
                self.sockets
                    .open_leg(address.clone(), opener, share, client)
            })?
        };
        let id = opened.id;
        let registration = Arc::new(Registration {
            sockets: Arc::clone(&self.sockets),
            id,
        });
        let context = crate::traces::current();
        let result = self
            .mailboxes
            .submit_wait_timed_as(
                &address,
                self.wall,
                WaitClass::Patient,
                move |s: &mut ActorState, waited| {
                    s.record_mailbox_wait(waited);
                    Box::pin(crate::traces::scope(context, s.ws_open(id, path, opener)))
                },
            )
            .await;
        // Restored, and it must wait: an answer before the 101, with when to
        // come back.
        if matches!(result, Ok(Err(OpenFailure::NotNow(_))))
            && let Some(left) = self.restore_waits.left(&address)
        {
            return Err(crate::websocket::OpenError::Restored(left));
        }
        let by_guest = matches!(result, Ok(Ok(Err(_))));
        // Only the guest's own reason reaches the client; host failures
        // (bucket errors, traps, node names) are logged, not shown.
        let refusal = match result {
            Ok(Ok(Ok(()))) => None,
            Ok(Ok(Err(reason))) => Some((1008, reason)),
            Err(MailboxError::Capacity(_)) => Some((1013, "try again later".to_owned())),
            Ok(Err(OpenFailure::Moved(why))) => {
                tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&address), %why, "websocket open: the actor left this node");
                return Err(crate::websocket::OpenError::Moving);
            }
            Ok(Err(OpenFailure::NotNow(e))) => {
                crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&address), error = %e, "websocket open: not now");
                return Err(crate::websocket::OpenError::Unavailable);
            }
            // The actor accepted the socket, and nobody may be told so: it
            // gets the close of a socket that broke, here if this node can
            // still run it. If it cannot (the hold is over, and no node
            // takes the event), the socket is in no node's `connections`,
            // as after a crash.
            Ok(Err(OpenFailure::Unsaved(e))) => {
                crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&address), error = %e, "websocket open: not now");
                self.sockets.begin_close(id);
                self.deliver_close(&address, id, 1006, String::new()).await;
                return Err(crate::websocket::OpenError::Unavailable);
            }
            Ok(Err(OpenFailure::Failed(e))) => {
                crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&address), error = %e, "websocket open failed");
                Some((1008, "unavailable".to_owned()))
            }
            // As the upgrade's own check answers them.
            Err(MailboxError::Full(_)) => return Err(crate::websocket::OpenError::Busy),
            // The actor's state could not be created, its event panicked, or
            // the node stops: the next try starts anew.
            Err(e) => {
                crate::traces::warn!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(&address), error = %e, "websocket open failed");
                return Err(crate::websocket::OpenError::Unavailable);
            }
        };
        Ok(Accepted {
            registration,
            address,
            id,
            outgoing: opened.outgoing,
            queued: opened.queued,
            closing: opened.closing,
            refusal,
            by_guest,
        })
    }

    /// A socket refused before its 101 is answered with an HTTP error
    /// instead (a hand-off, ADR 0027): it was never accepted, so no event
    /// sees it, and its slot is freed now.
    pub(super) fn discard_refused(&self, accepted: Accepted) {
        self.sockets.remove(accepted.id);
    }

    /// The upgrade failed after [`Self::accept_socket`]: the client is gone
    /// before its stream existed, so the actor sees an abnormal close.
    pub(super) async fn abandon_socket(self: Arc<Self>, accepted: Accepted) {
        let Accepted {
            registration: _registration,
            address,
            id,
            outgoing,
            refusal,
            ..
        } = accepted;
        drop(outgoing);
        if refusal.is_none() {
            self.sockets.begin_close(id);
            self.deliver_close(&address, id, 1006, String::new()).await;
        }
        self.sockets.remove(id);
    }

    /// Count payloads at the actor end. A relay copies opaque bytes.
    /// A local channel delivers the same messages through run_leg.
    fn received(&self, msg: &WsMessage) {
        if matches!(msg, WsMessage::Text(_) | WsMessage::Binary(_)) {
            self.usage
                .client
                .received
                .fetch_add(msg.len() as u64, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Owns one upgraded socket, accepted by [`Self::accept_socket`]: sends
    /// what the actor queued for it, then turns each message into an
    /// event, in order.
    pub(super) async fn run_socket<S>(
        self: Arc<Self>,
        accepted: Accepted,
        ws: tokio_tungstenite::WebSocketStream<S>,
        permit: Arc<crate::socket_limits::SessionPermit>,
    ) where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        use futures_util::{SinkExt, StreamExt};

        let Accepted {
            registration,
            address,
            id,
            mut outgoing,
            queued,
            closing,
            refusal,
            ..
        } = accepted;
        let (mut sink, mut stream) = ws.split();
        // The writer owns half of the transport. Even an aborted reader must
        // not release its reservations while that half is still alive.
        let writer_permit = Arc::clone(&permit);
        let writer_registration = Arc::clone(&registration);
        let sent_bytes = Arc::clone(&self.usage.client.sent);
        let mut writer = tokio::spawn(async move {
            let _permit = writer_permit;
            let _registration = writer_registration;
            while let Some(out) = outgoing.recv().await {
                let msg = match out {
                    Outgoing::Message(m) => m,
                    Outgoing::Close(code, reason) => {
                        let _ = sink.send(close_frame(code, reason)).await;
                        break;
                    }
                };
                let size = crate::websocket::queued_size(&msg);
                let bytes = crate::websocket::WritingBytes(Arc::clone(&queued), size);
                let payload =
                    matches!(msg, WsMessage::Text(_) | WsMessage::Binary(_)).then(|| msg.len());
                let sent = sink.send(msg).await;
                drop(bytes);
                if sent.is_err() {
                    break;
                }
                if let Some(n) = payload {
                    sent_bytes.fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
                }
            }
            let _ = sink.close().await;
        });
        let _cancel_writer = CancelWriter(writer.abort_handle());

        if let Some((code, reason)) = refusal {
            self.sockets
                .close(&address, id, code, truncate_reason(reason));
            if tokio::time::timeout(self.wall, &mut writer).await.is_err() {
                writer.abort();
                let _ = writer.await;
            }
            self.sockets.remove(id);
            return;
        }

        let (mut code, mut reason) = (1006_u16, String::new());
        let mut pinged = false;
        // Set once the server closed the socket: from then on no frame is
        // delivered, and the client's close is awaited until then only, so
        // a client that ignores the close (pinging on, say) cannot keep
        // the socket and its slot, or drive its actor.
        let mut closed_by_us: Option<tokio::time::Instant> = None;
        // Set once the writer ended on its own (its client stopped reading
        // past the write-idle limit, or the connection failed): nothing
        // more reaches the client, so the socket ends with 1006.
        let mut writer_ended = false;
        loop {
            // A silent client is pinged, then closed if it stays silent:
            // half-open connections would otherwise live forever.
            let wait = if pinged {
                crate::websocket::PONG_WAIT
            } else {
                self.ping_after
            };
            let next = match closed_by_us {
                Some(deadline) => match tokio::time::timeout_at(deadline, stream.next()).await {
                    Ok(next) => Ok(next),
                    Err(_) => break, // no close from the client: 1006
                },
                None => tokio::select! {
                    biased;
                    () = closing.notified() => {
                        closed_by_us = Some(tokio::time::Instant::now() + self.close_wait);
                        continue;
                    }
                    _ = &mut writer => {
                        writer_ended = true;
                        // A server close can finish its writer before this
                        // select observes the closing notification. The
                        // registry publishes that close before waking the
                        // writer: keep the slot until the client replies or
                        // the close wait expires, just as the notified arm.
                        if !self.sockets.is_open(&address, id) {
                            closed_by_us = Some(tokio::time::Instant::now() + self.close_wait);
                            continue;
                        }
                        break;
                    }
                    next = tokio::time::timeout(wait, stream.next()) => next,
                },
            };
            let frame = match next {
                Ok(Some(frame)) => frame,
                Ok(None) => break,
                Err(_) if pinged => {
                    self.sockets.close(&address, id, 1001, "idle".into());
                    code = 1001;
                    break;
                }
                Err(_) => {
                    pinged = true;
                    let _ =
                        self.sockets
                            .send(&address, id, WsMessage::Ping(bytes::Bytes::new()), None);
                    continue;
                }
            };
            if closed_by_us.is_some() {
                match frame {
                    Ok(WsMessage::Close(frame)) => {
                        (code, reason) = match frame {
                            Some(f) => (u16::from(f.code), f.reason.to_string()),
                            None => (1005, String::new()),
                        };
                        break;
                    }
                    Ok(_) => continue,
                    Err(_) => break,
                }
            }
            pinged = false;
            if let Ok(msg) = &frame {
                self.received(msg);
            }
            let msg = match frame {
                Ok(WsMessage::Text(t)) => WsMessageWit::Text(t.to_string()),
                Ok(WsMessage::Binary(b)) => WsMessageWit::Binary(b.to_vec()),
                Ok(WsMessage::Close(frame)) => {
                    if let Some(f) = frame {
                        code = u16::from(f.code);
                        reason = f.reason.to_string();
                    } else {
                        code = 1005;
                    }
                    break;
                }
                Ok(_) => continue, // ping, pong, raw frames
                Err(_) => break,
            };
            // One event per message, in order; waiting on it is the backpressure.
            let delivered = self
                .mailboxes
                .submit_wait_timed_as(
                    &address,
                    self.wall,
                    WaitClass::Patient,
                    move |s: &mut ActorState, waited| {
                        s.record_mailbox_wait(waited);
                        Box::pin(s.ws_message(id, msg))
                    },
                )
                .await;
            if let Err(error) = delivered {
                code = if matches!(error, MailboxError::Capacity(_)) {
                    1013
                } else {
                    1011
                };
                self.sockets
                    .close(&address, id, code, "actor unavailable".into());
                break;
            }
        }
        // Hide the closed socket but keep its existing capacity slot until
        // cleanup is delivered. Otherwise clients could create an unbounded
        // number of pending close tasks by reconnecting during pressure.
        self.sockets.begin_close(id);
        // The connection itself closes now: `begin_close` ended the
        // writer's queue, so it sends what is left and closes the sink;
        // dropping the read half releases the descriptor. Only the
        // registry slot waits for `on-close`, which may be held back by
        // capacity for a while.
        if !writer_ended && tokio::time::timeout(self.wall, &mut writer).await.is_err() {
            writer.abort();
            let _ = writer.await;
        }
        drop(stream);
        self.deliver_close(&address, id, code, reason).await;
        self.sockets.remove(id);
    }

    /// Owns one channel's local leg (ADR 0050, section 1), accepted by
    /// [`Self::accept_socket`] as any socket is: [`Self::run_socket`] with
    /// the channel in place of a transport. What the actor queued goes to
    /// the channel, which takes it as its window allows; the leg's close
    /// goes beside it at once, whatever the window. Each client message
    /// is one event, in order, and its window is given back once the
    /// event ran. Pings and the close wait are the channel socket's.
    pub(super) async fn run_leg(
        self: Arc<Self>,
        accepted: Accepted,
        leg: crate::channels::LegServer,
        permit: Arc<crate::socket_limits::SessionPermit>,
    ) {
        let Accepted {
            registration,
            address,
            id,
            mut outgoing,
            queued,
            closing,
            refusal,
            ..
        } = accepted;
        let crate::channels::LegServer {
            data,
            close,
            mut from_client,
            mut client_close,
            consumed,
            ..
        } = leg;
        // The rest of `leg` (its done mark) drops when this returns.
        let sent_bytes = Arc::clone(&self.usage.client.sent);
        let mut leg_close = close;
        let writer_registration = Arc::clone(&registration);
        let writer_permit = Arc::clone(&permit);
        let (closed_tx, closed_rx) = tokio::sync::oneshot::channel::<(u16, String)>();
        let mut writer = tokio::spawn(async move {
            let _permit = writer_permit;
            let _registration = writer_registration;
            loop {
                let msg = match outgoing.recv().await {
                    Some(Outgoing::Message(m)) => m,
                    Some(Outgoing::Close(code, reason)) => {
                        let _ = closed_tx.send((code, reason));
                        return;
                    }
                    None => return,
                };
                let size = crate::websocket::queued_size(&msg);
                // Still charged until the channel socket wrote it.
                let bytes = crate::websocket::WritingBytes(Arc::clone(&queued), size);
                // Handed to the channel when its window allows; a close
                // meanwhile wins, and drops what waits.
                tokio::select! {
                    biased;
                    (code, reason) = outgoing.close_requested() => {
                        drop(bytes);
                        let _ = closed_tx.send((code, reason));
                        return;
                    }
                    permit = data.reserve() => match permit {
                        Ok(permit) => {
                            sent_bytes.fetch_add(msg.len() as u64, std::sync::atomic::Ordering::Relaxed);
                            permit.send(crate::channels::Item { msg, charge: bytes });
                        }
                        Err(_) => return,
                    },
                }
            }
        });
        let _cancel_writer = CancelWriter(writer.abort_handle());
        let mut closed_rx = closed_rx;
        let say_closed = |leg_close: &mut Option<tokio::sync::oneshot::Sender<(u16, String)>>,
                          code: u16,
                          reason: String| {
            if let Some(tx) = leg_close.take() {
                let _ = tx.send((code, reason));
            }
        };

        if let Some((code, reason)) = refusal {
            say_closed(&mut leg_close, code, truncate_reason(reason));
            self.sockets.remove(id);
            return;
        }

        let (mut code, mut reason) = (1006_u16, String::new());
        loop {
            tokio::select! {
                biased;
                // The actor or the host closed it: the channel is told at
                // once, and the close event below has the same code.
                close = &mut closed_rx => {
                    match close {
                        Ok((c, r)) => {
                            (code, reason) = (c, truncate_reason(r));
                            say_closed(&mut leg_close, code, reason.clone());
                        }
                        // The writer ended without a close of its own: the
                        // channel stopped taking messages because the
                        // client closed it or went. Its code, if any.
                        Err(_) => {
                            if let Ok((c, r)) = (&mut client_close).await {
                                (code, reason) = (c, r);
                            }
                        }
                    }
                    break;
                }
                () = closing.notified() => {
                    // Its close is on the way to the writer.
                    continue;
                }
                next = crate::channels::from_client(&mut client_close, from_client.recv()) => match next {
                    Ok(crate::channels::LegIn::Message(msg)) => {
                        self.received(&msg);
                        let size = msg.len();
                        let msg = match msg {
                            WsMessage::Text(t) => WsMessageWit::Text(t.to_string()),
                            WsMessage::Binary(b) => WsMessageWit::Binary(b.to_vec()),
                            _ => continue,
                        };
                        let delivered = self
                            .mailboxes
                            .submit_wait_timed_as(&address, self.wall, WaitClass::Patient, move |s: &mut ActorState, waited| {
                                s.record_mailbox_wait(waited);
                                Box::pin(s.ws_message(id, msg))
                            })
                            .await;
                        consumed.add(size);
                        if let Err(error) = delivered {
                            let c = if matches!(error, MailboxError::Capacity(_)) {
                                1013
                            } else {
                                1011
                            };
                            self.sockets
                                .close(&address, id, c, "actor unavailable".into());
                        }
                    }
                    // The client's close, or the client gone (1006): what
                    // it queued is not delivered.
                    Err(said) => {
                        if let Some(said) = said {
                            (code, reason) = said;
                        }
                        break;
                    }
                }
            }
        }
        self.sockets.begin_close(id);
        if tokio::time::timeout(self.wall, &mut writer).await.is_err() {
            writer.abort();
            let _ = writer.await;
        }
        // A close from the actor after the client's: the client's code
        // stands, as on a socket.
        drop(leg_close);
        self.deliver_close(&address, id, code, reason).await;
        self.sockets.remove(id);
    }

    /// Delivers `on-websocket-close`, waiting for capacity as long as it
    /// takes: a close the actor never sees would leave its state wrong.
    ///
    /// It waits as a patient caller, up to the wall time, as the socket's
    /// open and messages do (#716): a mass disconnect of sockets whose
    /// actors were evicted would otherwise put every close ahead of the
    /// requests, calls and alarms, retrying in 250 ms waits, and turn them
    /// into 503s until the closes were through. One long wait keeps its
    /// place in the line; 250 ms waits retried would each draw a new one,
    /// behind every socket waiter.
    async fn deliver_close(&self, address: &ActorAddress, id: u64, code: u16, reason: String) {
        let retry_jitter = std::collections::hash_map::RandomState::new();
        let mut retry_ceiling_ms = 20_u64;
        let mut refusals = 0_u64;
        loop {
            let reason = reason.clone();
            match self
                .mailboxes
                .submit_wait_timed_as(
                    address,
                    self.wall,
                    WaitClass::Patient,
                    move |s: &mut ActorState, waited| {
                        s.record_mailbox_wait(waited);
                        Box::pin(s.ws_close(id, code, reason))
                    },
                )
                .await
            {
                Ok(()) => break,
                // These refusals guarantee the event never ran. Keep it
                // pending until accepted or shutdown; never replay Gone.
                Err(MailboxError::Capacity(_) | MailboxError::Full(_)) => {
                    let floor = retry_ceiling_ms / 2;
                    let random = std::hash::BuildHasher::hash_one(&retry_jitter, (id, refusals));
                    let delay = floor + random % (retry_ceiling_ms - floor + 1);
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    retry_ceiling_ms = (retry_ceiling_ms * 2).min(1_000);
                    refusals = refusals.wrapping_add(1);
                }
                Err(error) => {
                    tracing::debug!(app = %crate::logging::named(&self.app_name), actor = %crate::logging::actor(address), error = %error, "websocket close not delivered");
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::admission_tests::guests;
    use super::*;
    use futures_util::{SinkExt, StreamExt};

    #[tokio::test]
    async fn a_writer_finishing_the_server_close_still_waits_for_the_client() {
        let wasm = guests::build_guest("tests/guests/test-actor", "test_actor");
        let runtime = crate::test_runtime();
        let component = guests::compile(&runtime, &wasm);
        let dir = tempfile::tempdir().unwrap();
        let mut config = ActorConfig::new(dir.path());
        config.websocket_close_wait = Duration::from_secs(60);
        let service =
            ActorService::new(runtime, config, vec![("t".into(), component, wasm)]).unwrap();
        let address = ActorAddress::new("default", "t", "closing").unwrap();
        let permit = Arc::new(service.inner.sockets.reserve().unwrap());
        let (client_io, server_io) = tokio::io::duplex(4096);
        let handshake = tokio::spawn(tokio_tungstenite::accept_async(server_io));
        let (mut client, _) = tokio_tungstenite::client_async("ws://t/", client_io)
            .await
            .unwrap();
        let ws = handshake.await.unwrap().unwrap();
        let mut accepted = service
            .inner
            .accept_socket(address.clone(), "/echo".into(), Opener::Outside, None, None)
            .await
            .unwrap();
        assert!(accepted.refusal.is_none());
        let id = accepted.id;
        // Make the writer win before the reader observes its closing wake,
        // as when that wake arrives after select polled it as Pending.
        // The registry's close state and the real writer are unchanged.
        accepted.closing = Arc::new(tokio::sync::Notify::new());
        let inner = Arc::clone(&service.inner);
        let mut server = tokio::spawn(async move {
            inner.run_socket(accepted, ws, permit).await;
        });
        service
            .inner
            .sockets
            .close(&address, id, 1012, "moving".into());
        let frame = client.next().await.unwrap().unwrap();
        assert!(matches!(frame, WsMessage::Close(Some(frame)) if u16::from(frame.code) == 1012));
        // Withhold the client's queued close reply. Virtual time lets the
        // writer finish without relying on thread timing or a real sleep.
        tokio::time::pause();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), &mut server)
                .await
                .is_err(),
            "the writer's completion ended the socket before the client's close reply"
        );
        assert_eq!(service.inner.sockets.reserved_by(&address), 1);
        client.flush().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(service.inner.sockets.reserved_by(&address), 0);
        assert_eq!(service.inner.sockets.budget.in_use(), 0);
    }

    #[tokio::test]
    async fn websocket_actor_close_reaches_nonreading_client_with_full_queue() {
        let wasm = guests::build_guest("tests/guests/test-actor", "test_actor");
        let runtime = crate::test_runtime();
        let component = guests::compile(&runtime, &wasm);
        let dir = tempfile::tempdir().unwrap();
        let service = ActorService::new(
            runtime,
            ActorConfig::new(dir.path()),
            vec![("t".into(), component, wasm)],
        )
        .unwrap();
        let address = ActorAddress::new("default", "t", "slow").unwrap();
        let permit = Arc::new(service.inner.sockets.reserve().unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handshake = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            tokio_tungstenite::accept_async(tcp).await.unwrap()
        });
        let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/"))
            .await
            .unwrap();
        let ws = handshake.await.unwrap();
        // The connected client does not read while the actor fills the queue
        // and closes it. As in serving, the writer starts after the open hook.
        let accepted = service
            .inner
            .accept_socket(
                address.clone(),
                "/slow-close".into(),
                Opener::Outside,
                None,
                None,
            )
            .await
            .unwrap();
        assert!(accepted.refusal.is_none());
        let queued = Arc::clone(&accepted.queued);
        assert_eq!(queued.load(), 256 * 4);
        assert_eq!(service.inner.sockets.reserved_by(&address), 1);

        let inner = Arc::clone(&service.inner);
        let server = tokio::spawn(async move {
            inner.run_socket(accepted, ws, permit).await;
        });
        // Stop reading until the full queue's actor close has reached the
        // writer. No artificial CPU load or TCP-buffer-size race is needed.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let frame = tokio::time::timeout(Duration::from_secs(5), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let WsMessage::Close(Some(frame)) = frame else {
            panic!("queued data was not discarded: {frame:?}");
        };
        assert_eq!(u16::from(frame.code), 4802);
        assert_eq!(frame.reason, "slow");
        client.flush().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(queued.load(), 0);
        assert_eq!(service.inner.sockets.len(), 0);
        assert_eq!(service.inner.sockets.budget.in_use(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_socket_whose_writes_stall_is_closed_while_its_client_keeps_sending() {
        let wasm = guests::build_guest("tests/guests/test-actor", "test_actor");
        let runtime = crate::test_runtime();
        let component = guests::compile(&runtime, &wasm);
        let dir = tempfile::tempdir().unwrap();
        let service = ActorService::new(
            runtime,
            ActorConfig::new(dir.path()),
            vec![("t".into(), component, wasm)],
        )
        .unwrap();
        let address = ActorAddress::new("default", "t", "stalled").unwrap();
        let permit = Arc::new(service.inner.sockets.reserve().unwrap());
        // A small pipe, and a write-idle limit as the public port sets.
        let (client_io, server_io) = tokio::io::duplex(4096);
        let server_io = crate::http::stall::WriteIdle::new(server_io, Duration::from_millis(300));
        let handshake = tokio::spawn(tokio_tungstenite::accept_async(server_io));
        let (client, _) = tokio_tungstenite::client_async("ws://t/", client_io)
            .await
            .unwrap();
        let ws = handshake.await.unwrap().unwrap();
        let accepted = service
            .inner
            .accept_socket(address.clone(), "/echo".into(), Opener::Outside, None, None)
            .await
            .unwrap();
        assert!(accepted.refusal.is_none());
        let inner = Arc::clone(&service.inner);
        let server = tokio::spawn(async move {
            inner.run_socket(accepted, ws, permit).await;
        });
        // Sends on (text the actor echoes; no pings, whose answers would
        // fail on the read side) and never reads: the echoes fill the pipe
        // and the server's writes wait.
        let (mut sink, _unread) = client.split();
        let sending = tokio::spawn(async move {
            let text = "x".repeat(1024);
            loop {
                if sink
                    .send(WsMessage::Text(text.clone().into()))
                    .await
                    .is_err()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .expect("a socket whose writes stalled stayed open")
            .unwrap();
        sending.abort();
        assert_eq!(service.inner.sockets.len(), 0);
        assert_eq!(service.inner.sockets.budget.in_use(), 0);
        assert_eq!(service.inner.sockets.reserved_by(&address), 0);

        // The actor saw the close.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(crate::http::serve(
            listener,
            service,
            std::future::pending(),
        ));
        let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        tokio::io::AsyncWriteExt::write_all(
            &mut tcp,
            b"POST /actor/t/stalled/ws-closed HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )
        .await
        .unwrap();
        let mut raw = String::new();
        tokio::io::AsyncReadExt::read_to_string(&mut tcp, &mut raw)
            .await
            .unwrap();
        assert!(raw.starts_with("HTTP/1.1 200"), "{raw}");
        // One close callback (a chunked "1\n").
        assert!(raw.contains("\r\n\r\n2\r\n1\n\r\n"), "{raw}");
    }
}
