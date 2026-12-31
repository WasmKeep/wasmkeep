//! Requests: routing `/actor/<class>/<name>/...` to the actor's owner and
//! running it through the actor's mailbox.

use super::*;
use crate::metrics::usage::CountBody;

/// What to do with a request another node holds ([`ActorService::hold`]).
pub(super) enum Held {
    /// Kept, and time to ask for the actor again.
    Retry,
    /// Not kept, or no longer (`kept`): sent to the node as without the
    /// wait. One that was kept is sent there once and never again, whatever
    /// that node answers.
    Forward { kept: bool },
    /// Kept in vain: this answer.
    Answer(Response<HyperOutgoingBody>),
}

/// On an answer given before the event reached the actor's guest, which
/// a placed event's receiver turns into a refusal (ADR 0041, section 6):
/// no slot, or the node refused to run it. Never sent.
#[derive(Debug, Clone, Copy)]
pub(super) struct NotRun;

/// What a request kept in vain gets: the answer of one for an owner out of
/// this node's view.
pub(super) fn waited_in_vain() -> Response<HyperOutgoingBody> {
    crate::cluster::unavailable("the actor's node is not reachable; retry\n")
}

fn not_run(mut response: Response<HyperOutgoingBody>) -> Response<HyperOutgoingBody> {
    response.extensions_mut().insert(NotRun);
    response
}

/// The host's `500` for an event that started and answered nothing: it may have
/// written.
fn ended_unanswered() -> Response<HyperOutgoingBody> {
    crate::cluster::mark_unknown(text_response(
        StatusCode::INTERNAL_SERVER_ERROR,
        "actor error\n",
    ))
}

impl ServiceInner {
    /// Counts an event this node cannot run now, by cause, and logs why
    /// at WARN with the actor: the first of each cause in a minute, then
    /// one line with how many more (#663). `kind`: `request` or `call`.
    /// An event that started and ended without an answer (#814) is
    /// counted and limited the same way, with a line of its own.
    pub(super) fn not_now(&self, address: &ActorAddress, refused: &NotNow, kind: &'static str) {
        crate::metrics::unavailable(refused.cause);
        let cause = refused.cause.label();
        if !self.not_now_warns.allow(&self.app_labels, cause) {
            return;
        }
        if refused.cause.unanswered() {
            crate::traces::warn!(
                app = %crate::logging::named(&self.app_name),
                actor = %crate::logging::actor(address),
                kind = %kind,
                cause = %cause,
                why = %crate::logging::text(&refused.why),
                "the actor's event ended without an answer; it may have partly run"
            );
        } else {
            crate::traces::warn!(
                app = %crate::logging::named(&self.app_name),
                actor = %crate::logging::actor(address),
                kind = %kind,
                cause = %cause,
                why = %crate::logging::text(&refused.why),
                "this node cannot run the actor now; refused, retryable"
            );
        }
    }
}

/// Whether a mailbox error means the event never reached the actor: the
/// node stopping (`Closed`), no resident slot (`Capacity`), or the actor's
/// state could not be created (`Init`). `Gone` is not among them: the
/// event may have panicked part way, after a durable write, so a placed
/// event's sender must not run it a second time.
pub(super) fn never_ran(e: &MailboxError) -> bool {
    matches!(
        e,
        MailboxError::Closed(_) | MailboxError::Capacity(_) | MailboxError::Init { .. }
    )
}

/// An owner's answer to a request this node sent it, for the client: without
/// the mark of an actor that waits after a restore
/// ([`crate::cluster::ACTOR_BUSY`]), read already. No other mark is touched:
/// the answer can be this node's own, to another node.
fn to_client(mut response: Response<HyperOutgoingBody>) -> Response<HyperOutgoingBody> {
    response.headers_mut().remove(crate::cluster::ACTOR_BUSY);
    response
}

/// Whether an outside request may be placed (ADR 0041, section 1): it
/// did not come from another node, and its body is absent or declared at
/// [`crate::cluster::MAX_PLACED_BODY`] or less, so it can be read into
/// memory and run here after a refusal. A chunked body streams: never.
fn placeable_request<B: hyper::body::Body>(req: &Request<B>) -> bool {
    !crate::cluster::never_forward(req)
        && !req.headers().contains_key(hyper::header::TRANSFER_ENCODING)
        && (req.body().is_end_stream()
            || req
                .body()
                .size_hint()
                .exact()
                .is_some_and(|n| n <= crate::cluster::MAX_PLACED_BODY))
}

/// Whether a request is known to have no body.
fn has_no_body<B: hyper::body::Body>(req: &Request<B>) -> bool {
    req.body().is_end_stream() && !req.headers().contains_key(hyper::header::TRANSFER_ENCODING)
}

/// A copy of all of a request but its body.
fn parts_of<B>(req: &Request<B>) -> hyper::http::request::Parts {
    let mut copy = Request::new(());
    *copy.method_mut() = req.method().clone();
    *copy.uri_mut() = req.uri().clone();
    *copy.version_mut() = req.version();
    *copy.headers_mut() = req.headers().clone();
    *copy.extensions_mut() = req.extensions().clone();
    copy.into_parts().0
}

/// Removes every name of the host's `x-wasmkeep-` range from a request
/// from outside but the forwarded mark ([`crate::cluster::FORWARDED`]).
fn strip_outside_headers(headers: &mut hyper::HeaderMap) {
    let names: Vec<hyper::header::HeaderName> = headers
        .keys()
        .filter(|n| is_wasmkeep_header(n.as_str()) && n.as_str() != crate::cluster::FORWARDED)
        .cloned()
        .collect();
    for name in names {
        headers.remove(name);
    }
}

impl ActorService {
    /// Count each refusal once, including upgrades and standalone servers.
    pub(super) fn refuse_unverified_marker<B>(
        &self,
        req: &Request<B>,
    ) -> Response<HyperOutgoingBody> {
        crate::metrics::inc(&crate::metrics::METRICS.unverified_markers_refused);
        match &self.inner.cluster {
            Some(cluster) => cluster.refuse_unverified_marker(req),
            None => crate::cluster::hop_refusal(req.headers()),
        }
    }

    /// Handles `/actor/<class>/<name><rest>`: `rest` (with the query) is the
    /// path the guest sees. Never fails; errors become HTTP statuses.
    pub async fn handle(
        &self,
        class: &str,
        name: &str,
        req: Request<Incoming>,
    ) -> Response<HyperOutgoingBody> {
        self.handle_routed(class, name, req.map(|b| CountBody::new(b, None)))
            .await
    }

    pub(crate) async fn handle_routed(
        &self,
        class: &str,
        name: &str,
        mut req: Request<CountBody<Incoming>>,
    ) -> Response<HyperOutgoingBody> {
        // Only `actors.call` says which actor is calling: locally, or from
        // another node of the cluster proving it with the cluster secret
        // (in refuse mode, only on the cluster port: ADR 0011, phase B).
        // A client claiming either is not believed.
        // Judged once, by the router (`Cluster::signed_hop`); a hop it
        // refused stays refused.
        let signed_body = match self.inner.cluster.as_ref().map(|c| c.signed_hop(&req)) {
            None | Some(Ok(None)) => None,
            Some(Ok(Some(signed))) => Some(signed),
            Some(Err(why)) => {
                crate::traces::warn!(reason = why, "a signed hop refused");
                return crate::cluster::hop_refusal(req.headers());
            }
        };
        // A node's signed request with the hand-off's upgrade mark is a
        // relayed upgrade whose `Upgrade` header went missing (ADR 0027):
        // never a call, whatever it signs.
        if signed_body.is_some() && req.headers().contains_key(crate::cluster::UPGRADE_MARK) {
            crate::metrics::refused(crate::metrics::Refusal::Access);
            return text_response(StatusCode::FORBIDDEN, "a hand-off's relay is not a call\n");
        }
        let internal = signed_body.is_some();
        // A take's or an alarm hand-off's marker is honoured on a verified
        // node call only, and refused on any other request, on every port
        // (#484, item 2; ADR 0043's table, amended 2026-12-18): before
        // anything that answers (a 404 or 403 the sender reads as an
        // answer), places or forwards it. Served as a client's, its 200
        // would read as "held" or "armed" to a sender whose signature this
        // node could not check.
        if !internal && crate::cluster::carries_hop_marker(req.headers()) {
            return self.refuse_unverified_marker(&req);
        }
        // A hop from a node of another app (or of an older version) is
        // refused before anything else, its body unread (ADR 0022). The
        // header never reaches a guest.
        if let Some(refused) = self
            .inner
            .cluster
            .as_ref()
            .and_then(|cluster| cluster.wrong_app(&req, internal))
        {
            return crate::cluster::refuse_if_placed(req.headers(), refused);
        }
        // A placed wake-up (ADR 0041, section 8): its mark is believed only
        // under a signature that checked (a call's, or the forward's
        // proof, which signs the app read here, before it is removed).
        // Unchecked, it only says what the forwarded mark says: never
        // forwarded again, never placed.
        let placed = self
            .inner
            .cluster
            .as_ref()
            .and_then(|cluster| cluster.placed_mark(&req, signed_body.as_ref()));
        let dispatch = if internal {
            match crate::cluster::JobDispatch::read(req.headers(), &self.inner.tenant) {
                Ok(dispatch) => dispatch,
                Err(()) => return crate::cluster::hop_refusal(req.headers()),
            }
        } else {
            None
        };
        req.headers_mut().remove(crate::cluster::APP);
        if !read(&self.inner.classes).contains_key(class) {
            if dispatch.is_some() {
                return crate::cluster::job_not_sent();
            }
            // A placed wake-up for a class this node does not serve yet (a
            // deploy adding it is still on its way here): the sender, which
            // serves it, runs it (review item 1).
            if placed.is_some() {
                crate::metrics::placement_received(&self.inner.app_labels, "refused");
                return crate::cluster::placed_refusal("no such actor class here yet\n");
            }
            return text_response(StatusCode::NOT_FOUND, "no such actor class\n");
        }
        let address = match ActorAddress::new(&self.inner.tenant, class, name) {
            Ok(a) => a,
            Err(e) => return text_response(StatusCode::BAD_REQUEST, &format!("{e}\n")),
        };
        // A request from outside (or forwarded by a node, unsigned) carries
        // nothing of the host's range to the guest, as at the front's edge
        // (ADR 0023): a client cannot set the SDKs' key-value or queue
        // names an open actor might relay, nor any other. The forwarded
        // mark stays: the host reads it below, so the request is never
        // forwarded twice.
        if !internal {
            strip_outside_headers(req.headers_mut());
        }
        // Set by the host, never by the client: the same encoding as calls
        // (the name percent-encoded), so it is plain ASCII and unambiguous.
        req.headers_mut().remove("x-wasmkeep-actor");
        if let Ok(value) =
            hyper::header::HeaderValue::from_str(&crate::cluster::encode_address(&address))
        {
            req.headers_mut().insert("x-wasmkeep-actor", value);
        }
        // ADR 0010: outside requests may be refused, or kept from creating
        // actors. A request another node forwarded is checked again here
        // (it does not carry the cluster secret); the actor is resident on
        // its owner, so that check is immediate. Refused early here; the
        // event decides with the rules of the class it takes (ADR 0013).
        if !internal && self.early_rule(class, address.name()) == crate::access::Access::Internal {
            crate::metrics::refused(crate::metrics::Refusal::Access);
            return text_response(StatusCode::FORBIDDEN, "not reachable from outside\n");
        }
        let outside = !internal;
        let chain: Chain = if internal {
            req.headers()
                .get_all(CHAIN)
                .iter()
                .filter_map(|v| v.to_str().ok().and_then(decode_address))
                .collect::<Vec<_>>()
                .into()
        } else {
            req.headers_mut().remove(CALLER);
            req.headers_mut().remove(crate::cluster::CALLER_INCARNATION);
            Arc::from(Vec::new())
        };
        // Only a node's signed call may hand an alarm off (ADR 0014); the
        // marker never reaches a guest.
        let handoff = internal && req.headers().contains_key(ALARM_HANDOFF);
        req.headers_mut().remove(ALARM_HANDOFF);
        // The same for a take (ADR 0017).
        let take = internal && req.headers().contains_key(crate::cluster::TAKE);
        req.headers_mut().remove(crate::cluster::TAKE);
        // The secret never reaches a guest, nor a hand-off's mark (ADR
        // 0027), which only relayed upgrades carry.
        // The caller and its incarnation stay: the guest reads them
        // (checked above).
        for name in crate::cluster::HOP_PROOFS {
            if name != CALLER && name != crate::cluster::CALLER_INCARNATION {
                req.headers_mut().remove(name);
            }
        }

        let Some(signed) = signed_body else {
            // A request from outside that can wait for a dead node's actor
            // to be taken over: a GET or HEAD whose body is known to be
            // empty, so nothing is buffered and nothing of it was sent
            // anywhere. Its deadline counts from now.
            let deadline = self
                .inner
                .cluster
                .as_ref()
                .and_then(|cluster| cluster.failover.deadline_ms())
                .filter(|_| {
                    matches!(*req.method(), hyper::Method::GET | hyper::Method::HEAD)
                        && hyper::body::Body::is_end_stream(req.body())
                        && !crate::cluster::never_forward(&req)
                });
            let mut ticket: Option<crate::cluster::Ticket<'_>> = None;
            let mut req = req;
            if let (Some(mark), Some(cluster)) = (&placed, &self.inner.cluster) {
                return self
                    .run_placed(cluster, address, req, chain, outside, mark)
                    .await;
            }
            // An outside request for an actor nobody holds may be placed on
            // a lighter node (ADR 0041), from the same single read routing
            // makes anyway.
            let mut routed = None;
            if let Some(cluster) = &self.inner.cluster
                && cluster.placement_on()
                && placeable_request(&req)
            {
                let route = self.inner.event_route(&address).await;
                if route == Cold::Nobody && !self.inner.goes_home(cluster, &address) {
                    match self
                        .place_request(cluster, &address, req, &chain, outside)
                        .await
                    {
                        Ok(response) => return response,
                        Err(back) => req = *back,
                    }
                }
                routed = Some(route);
            }
            let mut reread = false;
            loop {
                // A kept request's try begins with a read of its own, and is
                // given up with the wait however long that takes. Handed over
                // to the actor here, it goes on as any other request.
                if let Some(kept) = ticket.as_mut() {
                    let Some(route) = kept.route(self.inner.cold_route(&address)).await else {
                        return waited_in_vain();
                    };
                    routed = Some(route);
                }
                let handback = match self
                    .dispatch_routed(
                        address.clone(),
                        req,
                        Arc::clone(&chain),
                        outside,
                        routed.take(),
                        // A streamed body cannot run here after a peer did
                        // not run it: never sent apart (`place_request`
                        // buffers the ones that may be).
                        false,
                    )
                    .await
                {
                    Ok(response) => {
                        if let Some(ticket) = ticket.take() {
                            Self::kept_request_answered(ticket, &response);
                        }
                        return response;
                    }
                    Err(handback) => handback,
                };
                return match &self.inner.cluster {
                    Some(cluster) => {
                        let Handback {
                            node,
                            req: back,
                            elsewhere,
                        } = *handback;
                        let held = self
                            .hold(
                                cluster,
                                &mut ticket,
                                (&node, elsewhere),
                                &address,
                                deadline,
                                crate::cluster::Kept::Request,
                            )
                            .await;
                        let kept = match held {
                            Held::Retry => {
                                req = back;
                                continue;
                            }
                            Held::Answer(response) => return response,
                            Held::Forward { kept } => kept,
                        };
                        // Already forwarded: answered 503 here, the peer
                        // never asked, so no reason to suspect it.
                        let sent = !crate::cluster::never_forward(&back);
                        // Sent here by another node, and another owner
                        // seen, maybe from this node's own hint, learned
                        // under a second ago and stale now: the record read
                        // once more (ADR 0040, amendment of 2026-11-22).
                        if !sent && !elsewhere && !reread {
                            reread = true;
                            routed = Some(self.inner.reread_route(&address).await);
                            req = back;
                            continue;
                        }
                        if let Some(ticket) = ticket.take() {
                            ticket.end("forwarded");
                        }
                        let req = back;
                        // Still another owner, from the record: marked, so
                        // the sender suspects nobody. A draining node's
                        // answer stays unmarked.
                        // A copy of one with no body, for a node that
                        // refuses it unrun since the record names another.
                        let copy = (sent && !elsewhere && !kept && has_no_body(&req))
                            .then(|| parts_of(&req));
                        let sent_ms = now_ms();
                        let asked = elsewhere.then(|| cluster.peer_instance(&node)).flatten();
                        let response = if !sent && !elsewhere {
                            crate::cluster::owner_changing(Some(&node))
                        } else {
                            cluster.forward(&node, req).await
                        };
                        if let Some(parts) = copy
                            && super::routing::owned_elsewhere(&response)
                        {
                            // By the record itself, past what this node or
                            // the actor's state here remembers.
                            let route = self.inner.reread_route(&address).await;
                            let body = bytes::Bytes::new();
                            return self
                                .run_buffered_routed(
                                    cluster,
                                    &address,
                                    (parts, body),
                                    &chain,
                                    outside,
                                    Some((route, true)),
                                )
                                .await;
                        }
                        if response.status().is_server_error()
                            && !super::routing::waits_there(&response)
                        {
                            if elsewhere && sent && super::routing::peer_failed(&response) {
                                // Down, unreachable, or draining itself: not
                                // chosen again for a while (ADR 0014).
                                cluster.suspect_asked(&node, asked);
                            } else if !elsewhere {
                                self.inner.forget_owner(&address);
                            }
                        } else if !elsewhere {
                            self.inner
                                .owner_answered(&address, &node, sent_ms, &response);
                        }
                        to_client(response)
                    }
                    None => text_response(StatusCode::INTERNAL_SERVER_ERROR, "actor error\n"),
                };
            }
        };
        // A node's call: its body must be the one it signed. Only a valid
        // signature gets this far, so only nodes make us buffer a body.
        let (parts, body) = req.into_parts();
        let max = usize::try_from(crate::http::MAX_BODY_BYTES).unwrap_or(usize::MAX);
        // Bounded in time too: the whole body is read before the actor runs.
        let read = http_body_util::BodyExt::collect(http_body_util::Limited::new(body, max));
        let Ok(Ok(body)) = tokio::time::timeout(SIGNED_BODY_TIMEOUT, read).await else {
            return text_response(
                StatusCode::BAD_REQUEST,
                "call body unreadable or too large\n",
            );
        };
        let body = body.to_bytes();
        if crate::cluster::body_sha256(&body) != signed.body {
            return text_response(
                StatusCode::FORBIDDEN,
                "the body does not match the node's signature\n",
            );
        }
        // Spent only now: a copy sent ahead with another body was refused
        // above without using up the real call's signature.
        // A replay is 403; a call signed before this node started, or one
        // past a full record, is 503, so the sender signs it again or
        // runs a placed event itself, never taking it for the actor's.
        let spent = self
            .inner
            .cluster
            .as_ref()
            .map_or(Err(crate::cluster::SignatureRefused::Used), |cluster| {
                cluster.first_use(&signed, handoff || take)
            });
        if let Err(why) = spent {
            return why.answer(&parts.headers);
        }
        if handoff {
            return self.accept_alarm(&address, &body);
        }
        if take {
            return self.accept_take(&address, &body).await;
        }
        let body = http_body_util::BodyExt::map_err(
            http_body_util::Full::new(body),
            |never: std::convert::Infallible| -> wasmtime_wasi_http::Error { match never {} },
        );
        let mut req = Request::from_parts(parts, body);
        if let Some(dispatch) = dispatch {
            req.extensions_mut().insert(dispatch);
        }
        if let Some(cluster) = &self.inner.cluster {
            req.extensions_mut().insert(cluster.start_by(&signed));
        }
        if let (Some(mark), Some(cluster)) = (&placed, &self.inner.cluster) {
            return self
                .run_placed(cluster, address, req, chain, outside, mark)
                .await;
        }
        // A call is never forwarded twice (the calling node sent it to the
        // owner it saw); the calling actor gets the 503.
        let changing = || crate::cluster::unavailable("actor ownership is changing; retry\n");
        let handback = match self
            .dispatch(address.clone(), req, Arc::clone(&chain), outside)
            .await
        {
            Ok(response) => return response,
            Err(handback) => *handback,
        };
        // Draining, or moving it away: unmarked, so its sender suspects
        // this node (ADR 0014).
        if handback.elsewhere {
            return changing();
        }
        // Another owner, maybe from this node's own hint, learned under a
        // second ago and stale now (the owner released it since): read
        // the record once more. Still another owner: marked, so the sender
        // takes the ordinary path to it and suspects nobody (ADR 0040,
        // amendment of 2026-11-22).
        let routed = Some(self.inner.reread_route(&address).await);
        match self
            .dispatch_routed(address.clone(), handback.req, chain, outside, routed, false)
            .await
        {
            Ok(response) => response,
            Err(handback) if handback.elsewhere => changing(),
            Err(handback) => crate::cluster::owner_changing(Some(&handback.node)),
        }
    }

    /// An outside request for `address`, which nobody holds (ADR 0041):
    /// placed on a lighter node if the rule says so, and that node's
    /// answer returned, or run here after a refusal. `Err` hands the
    /// request back, untouched, to run here as usual.
    async fn place_request(
        &self,
        cluster: &crate::cluster::Cluster,
        address: &ActorAddress,
        req: Request<CountBody<Incoming>>,
        chain: &Chain,
        outside: bool,
    ) -> Result<Response<HyperOutgoingBody>, Box<Request<CountBody<Incoming>>>> {
        use crate::cluster::{Choice, Hop};
        let app = &self.inner.app_labels;
        // The forward's proof needs the client's address (ADR 0038).
        let signable = req.extensions().get::<crate::http::PeerAddress>().is_some();
        // Asked first, charging nothing: the body is read only for a
        // wake-up that would be placed, and the credit is charged once it
        // has arrived (review item 4). Kept, the request streams as ever.
        if !cluster.would_place(address, super::load::rooms(&self.inner), signable) {
            if let Choice::Keep(reason) =
                cluster.choose_placement(address, super::load::rooms(&self.inner), signable)
            {
                crate::metrics::placement_kept(app, reason);
            }
            // Kept here, but this node holds the actor's companion (ADR
            // 0041, amendment of 2026-11-22): read into memory, so that if
            // the peer it is sent to does not run it, it runs here.
            if !self.inner.companion_here(cluster, address) {
                return Err(Box::new(req));
            }
            let (parts, body) = req.into_parts();
            let max = usize::try_from(crate::cluster::MAX_PLACED_BODY).unwrap_or(usize::MAX);
            let read = http_body_util::BodyExt::collect(http_body_util::Limited::new(body, max));
            let Ok(Ok(body)) = tokio::time::timeout(PLACED_BODY_TIMEOUT, read).await else {
                return Ok(text_response(
                    StatusCode::BAD_REQUEST,
                    "request body unreadable or too large\n",
                ));
            };
            return Ok(self
                .run_buffered(cluster, address, parts, body.to_bytes(), chain, outside)
                .await);
        }
        // Read into memory, so that a refusal can run it here (section 6),
        // within [`PLACED_BODY_TIMEOUT`]: nothing runs before it has come.
        let (parts, body) = req.into_parts();
        let max = usize::try_from(crate::cluster::MAX_PLACED_BODY).unwrap_or(usize::MAX);
        let read = http_body_util::BodyExt::collect(http_body_util::Limited::new(body, max));
        let Ok(Ok(body)) = tokio::time::timeout(PLACED_BODY_TIMEOUT, read).await else {
            return Ok(text_response(
                StatusCode::BAD_REQUEST,
                "request body unreadable or too large\n",
            ));
        };
        let body = body.to_bytes();
        let (node, fill) =
            match cluster.choose_placement(address, super::load::rooms(&self.inner), signable) {
                Choice::Place { node, fill } => (node, fill),
                // Its numbers moved while the body arrived: run here.
                Choice::Keep(reason) => {
                    crate::metrics::placement_kept(app, reason);
                    return Ok(self
                        .run_buffered(cluster, address, parts, body, chain, outside)
                        .await);
                }
                Choice::NotPlaceable => {
                    return Ok(self
                        .run_buffered(cluster, address, parts, body, chain, outside)
                        .await);
                }
            };
        let hop = Request::from_parts(parts.clone(), http_body_util::Full::new(body.clone()));
        let sent = cluster.forward_placed(&node, hop, fill).await;
        crate::metrics::placement_sent(app, "request", sent.outcome());
        Ok(match sent {
            Hop::Answered(response) => {
                // It ran there: the next requests skip the record read. An
                // access answer names no node and sets no hint.
                if response
                    .headers()
                    .get(SERVED_BY)
                    .is_some_and(|v| v.as_bytes() == node.as_bytes())
                {
                    self.inner.remember_owner(address, &node);
                }
                to_client(response)
            }
            Hop::Refused | Hop::Unsent | Hop::Apart => {
                // The receiver holds the actor's companion: no backoff.
                if !matches!(sent, Hop::Apart) {
                    cluster.placement_backoff(&node);
                }
                // By the record itself: since it named nobody, this node or
                // the actor's state here may have learned an owner that is
                // one no more.
                let route = self.inner.reread_route(address).await;
                let event = (parts, body);
                self.run_buffered_routed(
                    cluster,
                    address,
                    event,
                    chain,
                    outside,
                    Some((route, false)),
                )
                .await
            }
            Hop::Failed(why) => {
                cluster.placement_backoff(&node);
                crate::traces::warn!(node, error = %why, "a placed request's hop failed");
                // It may have run there: never run again here, and the
                // client is told the outcome is unknown.
                crate::cluster::outcome_unknown("the actor's node did not answer")
            }
        })
    }

    /// A request that was to be placed and stays, run here by the ordinary
    /// path (ADR 0041, section 6): the record read again, then acquired, or
    /// forwarded once to an owner that appeared.
    async fn run_buffered(
        &self,
        cluster: &crate::cluster::Cluster,
        address: &ActorAddress,
        parts: hyper::http::request::Parts,
        body: bytes::Bytes,
        chain: &Chain,
        outside: bool,
    ) -> Response<HyperOutgoingBody> {
        self.run_buffered_routed(cluster, address, (parts, body), chain, outside, None)
            .await
    }

    /// [`Self::run_buffered`], by `routed` if the record was read already,
    /// with whether an owner refused the request before.
    async fn run_buffered_routed(
        &self,
        cluster: &crate::cluster::Cluster,
        address: &ActorAddress,
        (mut parts, body): (hyper::http::request::Parts, bytes::Bytes),
        chain: &Chain,
        outside: bool,
        routed: Option<(Cold, bool)>,
    ) -> Response<HyperOutgoingBody> {
        let mut resent = routed.as_ref().is_some_and(|(_, refused)| *refused);
        let mut routed = routed.map(|(route, _)| route);
        fn never(never: std::convert::Infallible) -> wasmtime_wasi_http::Error {
            match never {}
        }
        let full = |body: &bytes::Bytes| {
            http_body_util::BodyExt::map_err(http_body_util::Full::new(body.clone()), never)
        };
        // The record read again; kept apart from a companion held here if
        // nobody holds the actor (ADR 0041, amendment of 2026-11-22).
        let mut apart = true;
        let mut req = Request::from_parts(parts.clone(), full(&body));
        loop {
            let handback = match self
                .dispatch_routed(
                    address.clone(),
                    req,
                    Arc::clone(chain),
                    outside,
                    routed.take(),
                    apart,
                )
                .await
            {
                Ok(response) => return response,
                Err(handback) => *handback,
            };
            let Handback {
                node,
                req: back,
                elsewhere,
            } = handback;
            // As it came back: what this node charged for it stays charged,
            // here again or at the peer.
            (parts, _) = back.into_parts();
            let hop = Request::from_parts(parts.clone(), http_body_util::Full::new(body.clone()));
            let asked = elsewhere.then(|| cluster.peer_instance(&node)).flatten();
            let response = cluster.forward(&node, hop).await;
            if elsewhere {
                if super::routing::not_run_by_peer(&response) {
                    // Not a peer that saw another owner: the ordinary path
                    // goes to that owner.
                    if super::routing::peer_failed(&response) {
                        cluster.suspect_asked(&node, asked);
                    }
                    // Sent apart and not run there: run it here, once.
                    if apart {
                        apart = false;
                        req = Request::from_parts(parts.clone(), full(&body));
                        continue;
                    }
                } else if super::routing::peer_failed(&response) {
                    cluster.suspect_asked(&node, asked);
                }
            } else if !resent && super::routing::owned_elsewhere(&response) {
                // Not run there: once more, by the record.
                resent = true;
                routed = Some(self.inner.reread_route(address).await);
                req = Request::from_parts(parts.clone(), full(&body));
                continue;
            } else if response.status().is_server_error() && !super::routing::waits_there(&response)
            {
                self.inner.forget_owner(address);
            }
            return to_client(response);
        }
    }

    /// A placed event that arrived (ADR 0041, sections 5 and 6): run here
    /// if this node takes it, never forwarded or placed again; otherwise
    /// refused with the mark, and its sender runs it.
    async fn run_placed<B>(
        &self,
        cluster: &crate::cluster::Cluster,
        address: ActorAddress,
        req: Request<B>,
        chain: Chain,
        outside: bool,
        mark: &crate::cluster::Mark,
    ) -> Response<HyperOutgoingBody>
    where
        B: hyper::body::Body<Data = bytes::Bytes> + Send + 'static,
        B::Error: Into<wasmtime_wasi_http::Error>,
    {
        use wasmkeep_cluster::placement::Arrival;
        let app = &self.inner.app_labels;
        let refuse = |outcome: &str, text: &str| {
            crate::metrics::placement_received(app, outcome);
            crate::cluster::placed_refusal(text)
        };
        if !cluster.takes_actors() || cluster.move_names(&address) {
            return refuse("refused", "this node does not take this actor now; retry\n");
        }
        // Kept apart from a companion this node holds (ADR 0041, amendment
        // of 2026-11-22): its sender runs it, or sends it apart.
        if self.inner.companion_here(cluster, &address) {
            crate::metrics::placement_received(app, "apart");
            return crate::cluster::apart_refusal("this node holds the actor's companion\n");
        }
        let reservation = match cluster.arrive(mark, || super::load::rooms(&self.inner)) {
            Ok(reservation) => reservation,
            Err(Arrival::NoReturn) => {
                return refuse("returned", "this node placed an actor there just now\n");
            }
            Err(Arrival::Capacity) => {
                return refuse("fuller", "this node is not the lighter one\n");
            }
            Err(Arrival::InvalidMark | Arrival::Accept) => {
                return refuse("refused", "the placed mark is not valid\n");
            }
        };
        let ran = self
            .dispatch(address.clone(), req, Arc::clone(&chain), outside)
            .await;
        // Another owner, maybe one remembered here that is one no more: the
        // sender read that nobody holds the actor. By the record itself, once
        // more, as for any other node's event: a refusal would back this node
        // off, and wake the actor on the fuller one.
        let ran = match ran {
            Err(back) if !back.elsewhere => {
                let route = self.inner.reread_route(&address).await;
                self.dispatch_routed(address, back.req, chain, outside, Some(route), false)
                    .await
            }
            ran => ran,
        };
        match ran {
            // Another holder, or this node draining: it did not run.
            Err(_) => refuse("refused", "another node holds the actor; retry\n"),
            Ok(response) if response.extensions().get::<NotRun>().is_some() => {
                crate::metrics::placement_received(app, "refused");
                crate::cluster::mark_refused(response)
            }
            Ok(response) => {
                // Handed to the guest: acquired here. An access answer
                // (403, 404) is the client's and carries no mark.
                // An actor error (500) ran here too (review item 8).
                // So did an answer of unknown outcome.
                if response.headers().contains_key(SERVED_BY)
                    || response.headers().contains_key(crate::cluster::OUTCOME)
                    || response.status() == StatusCode::INTERNAL_SERVER_ERROR
                {
                    reservation.accepted();
                    crate::metrics::placement_received(app, "acquired");
                }
                response
            }
        }
    }

    /// A request (or an upgrade) for `address` came back naming `owner`,
    /// another node. Keeps it if waiting for a takeover can serve it
    /// (`Cluster::keep`), and says what to do once the wait ends. `ticket`
    /// is the request's place while it is kept: `None` at first, and set
    /// on [`Held::Retry`]. `elsewhere`: the node is one this node hands the
    /// request to, not an owner to wait for. `deadline`: `None` for a
    /// request that is never kept.
    pub(super) async fn hold<'a>(
        &self,
        cluster: &'a crate::cluster::Cluster,
        ticket: &mut Option<crate::cluster::Ticket<'a>>,
        (owner, elsewhere): (&str, bool),
        address: &ActorAddress,
        deadline: Option<u64>,
        kind: crate::cluster::Kept,
    ) -> Held {
        use crate::cluster::{HandedBack, Waited};
        if !elsewhere {
            cluster.read_history_early(owner, address);
        }
        let Some(deadline) = deadline else {
            return Held::Forward { kept: false };
        };
        let kept_before = ticket.is_some();
        match crate::cluster::handed_back(ticket, owner, elsewhere) {
            HandedBack::Wait => {}
            HandedBack::Send => return Held::Forward { kept: kept_before },
            HandedBack::TooLate => return Held::Answer(waited_in_vain()),
        }
        let mut kept = match ticket.take() {
            Some(mut kept) => {
                kept.refused();
                kept
            }
            None => match cluster.keep(owner, address, deadline, kind) {
                Some(kept) => kept,
                None => return Held::Forward { kept: false },
            },
        };
        match kept.wait().await {
            Waited::Try => {
                // Asked afresh: not answered from what this node remembers.
                self.inner.forget_owner(address);
                *ticket = Some(kept);
                Held::Retry
            }
            Waited::Leave => Held::Forward { kept: true },
            Waited::GiveUp => Held::Answer(waited_in_vain()),
        }
    }

    /// A kept request was answered here: by its actor, or otherwise (the
    /// node full, the actor refused, a restore that failed).
    fn kept_request_answered(
        ticket: crate::cluster::Ticket<'_>,
        response: &Response<HyperOutgoingBody>,
    ) {
        ticket.end(if response.headers().contains_key(SERVED_BY) {
            "served"
        } else {
            "answered_other"
        });
    }

    /// Runs a request on the actor's mailbox. Hands the request back with
    /// the owner's id if another node owns the actor.
    pub(super) async fn dispatch<B>(
        &self,
        address: ActorAddress,
        req: Request<B>,
        chain: Chain,
        outside: bool,
    ) -> Result<Response<HyperOutgoingBody>, Box<Handback<B>>>
    where
        B: hyper::body::Body<Data = bytes::Bytes> + Send + 'static,
        B::Error: Into<wasmtime_wasi_http::Error>,
    {
        self.dispatch_routed(address, req, chain, outside, None, false)
            .await
    }

    /// [`Self::dispatch`], with the route already read for this request
    /// (`routed`), so that a placement's decision costs no second read.
    /// `own`: a wake-up of this node's own, whose body can be run here again
    /// (buffered): an actor kept apart from a companion held here is then
    /// sent to a peer if the route read answers that nobody holds it (ADR
    /// 0041, amendment of 2026-11-22). `false` for an event another node
    /// sent, or a streamed body.
    pub(super) async fn dispatch_routed<B>(
        &self,
        address: ActorAddress,
        mut req: Request<B>,
        chain: Chain,
        outside: bool,
        routed: Option<Cold>,
        own: bool,
    ) -> Result<Response<HyperOutgoingBody>, Box<Handback<B>>>
    where
        B: hyper::body::Body<Data = bytes::Bytes> + Send + 'static,
        B::Error: Into<wasmtime_wasi_http::Error>,
    {
        let route = match routed {
            Some(route) => route,
            None => self.inner.event_route(&address).await,
        };
        let apart = own && route.nobody();
        let reread = matches!(route, Cold::Reread { .. });
        if let Cold::Owner(owner) = route {
            return Err(Box::new(Handback {
                node: owner,
                req,
                elsewhere: false,
            }));
        }
        if let Some(response) = super::deploys::finish_ingress(&mut req) {
            return Ok(response);
        }
        if let Some(context) = crate::traces::current() {
            req.extensions_mut().insert(context);
        }
        let hop = crate::cluster::never_forward(&req);
        let (response_tx, response_rx) = oneshot::channel();
        let event = self.inner.mailboxes.submit_wait_timed(
            &address,
            ADMISSION_WAIT,
            move |state: &mut ActorState, waited| {
                state.record_mailbox_wait(waited);
                if reread {
                    state.owner_hint = None;
                }
                Box::pin(async move {
                    state
                        .owned_request(req, response_tx, chain, outside, apart)
                        .await;
                })
            },
        );

        // The response is available as soon as the guest sets it; the event
        // itself keeps running (streaming the body) inside the mailbox.
        let event = tokio::spawn(event);
        match response_rx.await {
            Ok(Outcome::Served(mut response)) => {
                // The host's mark only (ADR 0041): a guest cannot make a
                // placed event's sender run it a second time.
                response.headers_mut().remove(crate::cluster::PLACED);
                response.headers_mut().remove(crate::cluster::PLACED_REASON);
                if let Some(cluster) = &self.inner.cluster
                    && let Ok(v) = hyper::header::HeaderValue::from_str(&cluster.node_id)
                {
                    response.headers_mut().insert(SERVED_BY, v);
                }
                Ok(response)
            }
            Ok(Outcome::NotOwner(owner, req)) => {
                self.inner.mailboxes.hibernate(&address);
                self.inner.remember_owner(&address, &owner);
                Err(Box::new(Handback {
                    node: owner,
                    req,
                    elsewhere: false,
                }))
            }
            Ok(Outcome::Elsewhere(peer, req)) => {
                self.inner.mailboxes.hibernate(&address);
                Err(Box::new(Handback {
                    node: peer,
                    req,
                    elsewhere: true,
                }))
            }
            Ok(Outcome::Failed(e)) => {
                crate::traces::warn!(app = %crate::logging::named(&self.inner.app_name), actor = %crate::logging::actor(&address), error = %crate::logging::text(&e), "event failed");
                Ok(text_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "actor error\n",
                ))
            }
            Ok(Outcome::Refused(refused)) => {
                self.inner.not_now(&address, &refused, "request");
                if refused.job_unsent {
                    return Ok(crate::cluster::job_not_sent());
                }
                if let Some(left) = refused.after {
                    return Ok(super::restore_wait::waiting_response(left, hop));
                }
                let waits =
                    |cluster: &Arc<crate::cluster::Cluster>| cluster.waits_for_witness(&address);
                Ok(not_run(crate::cluster::unavailable(
                    if self.inner.cluster.as_ref().is_some_and(waits) {
                        "the actor waits for a node that may have its last writes; retry\n"
                    } else {
                        "this node cannot run the actor now; retry\n"
                    },
                )))
            }
            // It names no node, as an answer that no guest made: a caller over a hop
            // keeps its outcome.
            Ok(Outcome::Unknown) => Ok(super::gated::unknown_answer()),
            Ok(Outcome::Ended(_)) => Ok(ended_unanswered()),
            Ok(Outcome::Missing) => {
                crate::metrics::refused(crate::metrics::Refusal::Access);
                Ok(text_response(StatusCode::NOT_FOUND, "no such actor\n"))
            }
            Ok(Outcome::Forbidden) => {
                crate::metrics::refused(crate::metrics::Refusal::Access);
                Ok(text_response(
                    StatusCode::FORBIDDEN,
                    "not reachable from outside\n",
                ))
            }
            Err(_) => Ok(match event.await {
                Ok(Err(MailboxError::Capacity(_))) => {
                    crate::metrics::refused(crate::metrics::Refusal::Capacity);
                    not_run(capacity_response())
                }
                Ok(Err(MailboxError::Full(_))) => {
                    crate::metrics::refused(crate::metrics::Refusal::Overloaded);
                    text_response(StatusCode::TOO_MANY_REQUESTS, "actor overloaded\n")
                }
                Ok(Err(e)) if never_ran(&e) => {
                    crate::traces::warn!(app = %crate::logging::named(&self.inner.app_name), actor = %crate::logging::actor(&address), error = %e, "event not run");
                    crate::metrics::refused(crate::metrics::Refusal::Unavailable);
                    // Not run (the mailboxes closed: a stop): a placed
                    // event's sender runs it (review item 2).
                    not_run(text_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "actor unavailable\n",
                    ))
                }
                // The event started and ended with no response: cut by
                // its wall or a lease lapse, a trap, or a panic (`Gone`:
                // it may have partly run). A durable write in it may have
                // landed: the outcome is unknown.
                _ => ended_unanswered(),
            }),
        }
    }
}

#[cfg(test)]
mod spellings {
    #![allow(clippy::unwrap_used)] // test code

    /// Every place that removes the host's headers from what came from outside removes
    /// both spellings: many a library reads `x_wasmkeep_caller` as `x-wasmkeep-caller`,
    /// and a client must not say who is calling on any port.
    #[test]
    fn both_spellings_of_the_hosts_headers_are_removed_everywhere() {
        type Strip = fn(&mut hyper::HeaderMap);
        let strips: [(&str, Strip); 3] = [
            ("an actor's request", super::strip_outside_headers),
            ("the front's request", crate::front::strip_wasmkeep_headers),
            (
                "the HTTPS port, and several apps",
                crate::http::apps::strip_node_headers,
            ),
        ];
        for (where_, strip) in strips {
            let mut headers = hyper::HeaderMap::new();
            for name in [
                "x-wasmkeep-caller",
                "x_wasmkeep_caller",
                "x_wasmkeep-caller",
                "x-wasmkeep_kv-expect",
                "X_Wasmkeep_Chain",
                "x-wasmkeeper",
                "x_other",
                "accept",
            ] {
                let name = hyper::header::HeaderName::from_bytes(name.as_bytes()).unwrap();
                headers.append(name, hyper::header::HeaderValue::from_static("v"));
            }
            strip(&mut headers);
            let mut left: Vec<_> = headers.keys().map(|n| n.as_str().to_owned()).collect();
            left.sort();
            assert_eq!(left, ["accept", "x-wasmkeeper", "x_other"], "{where_}");
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)] // test code

    use std::sync::{Arc, Mutex};

    use super::*;

    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Logs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// A call by an actor of this node is not run once the node lost that
    /// actor, whoever still waits for the answer (ADR 0058, section 1.2).
    #[tokio::test]
    async fn a_call_whose_caller_this_node_lost_is_not_run() {
        let data = tempfile::tempdir().unwrap();
        let wasm = super::super::admission_tests::guests::build_guest(
            "tests/guests/test-actor",
            "test_actor",
        );
        let runtime = crate::test_runtime();
        let component = runtime.compile(&wasm).unwrap();
        let config = ActorConfig::new(data.path());
        let service =
            ActorService::new(runtime, config, vec![("test".into(), component, wasm)]).unwrap();
        let address = ActorAddress::new("default", "test", "callee").unwrap();
        let (view, validity) = crate::cluster::LeaseView::lapsable(1);
        for (held, status) in [(true, 200), (false, 503)] {
            if !held {
                validity.invalidate();
            }
            let mut req = Request::post("/durable")
                .header(hyper::header::HOST, "t")
                .body(http_body_util::Empty::<bytes::Bytes>::new())
                .unwrap();
            req.extensions_mut()
                .insert(crate::cluster::CallerHold(view.clone()));
            let Ok(response) = service
                .dispatch(address.clone(), req, Arc::from(Vec::new()), false)
                .await
            else {
                panic!("handed back");
            };
            assert_eq!(response.status().as_u16(), status);
            assert_eq!(response.extensions().get::<NotRun>().is_some(), !held);
        }
    }

    /// #663: a request the node refuses with "this node cannot run the
    /// actor now" leaves a line at the default level (a warning) that says
    /// why, whichever path refused it: here a value the class requires is
    /// not set, a refusal that logs nothing on its own way.
    #[tokio::test]
    async fn a_refused_request_logs_why_at_the_default_level() {
        let logs = Logs::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .with_writer(move || writer.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let data = tempfile::tempdir().unwrap();
        let wasm = super::super::admission_tests::guests::build_guest(
            "tests/guests/test-actor",
            "test_actor",
        );
        let runtime = crate::test_runtime();
        let component = runtime.compile(&wasm).unwrap();
        let mut config = ActorConfig::new(data.path());
        config
            .requires
            .insert("test".into(), ["TOKEN".to_owned()].into_iter().collect());
        let service =
            ActorService::new(runtime, config, vec![("test".into(), component, wasm)]).unwrap();
        let address = ActorAddress::new("default", "test", "refused").unwrap();
        let req = Request::builder()
            .uri("/fired")
            .body(http_body_util::Empty::<bytes::Bytes>::new())
            .unwrap();
        let Ok(response) = service
            .dispatch(address, req, Arc::from(Vec::new()), true)
            .await
        else {
            panic!("handed back");
        };
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        let line = text
            .lines()
            .find(|l| l.contains("this node cannot run the actor now"))
            .unwrap_or_else(|| panic!("no line for the refusal in:\n{text}"));
        assert!(line.contains("WARN"), "{line}");
        assert!(line.contains("TOKEN is not set"), "{line}");
        assert!(line.contains("test/refused"), "{line}");
    }
}
