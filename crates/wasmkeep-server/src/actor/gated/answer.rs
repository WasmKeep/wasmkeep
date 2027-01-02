//! The room of one event's answer, as the event and the task that carries
//! the answer share it (ADR 0067, amendment of 2027-01-01).
//!
//! It has a [`Place`] and knows what the carrier holds of the answer. While
//! its event runs it keeps a small place at least; once the event ended, or
//! left for another actor, what is held and no more ([`Answer::settle`]).
//! The event's side ends with [`EventRoom`], the carrier's with
//! [`Carrier`]: both by their drop, so a cut, a trap, a panic and a caller
//! that left all give back what they had, once.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use http_body::Frame;

use wasmtime_wasi_http::p2::bindings::http::types::ErrorCode;

use super::ASK_CAPTURE;
use crate::replica::{
    BODY_BYTES, FRAME_BYTES, Gate, GatePosition as Position, PLACE_BYTES, Place, PlaceAsked, Room,
};

/// What an answer counts for beside its header bytes, or its words.
pub(in crate::actor) const HEAD_BYTES: u64 = 256;

/// The longest words of an error: what a place has left.
#[allow(clippy::cast_possible_truncation)]
pub(in crate::actor) const WORDS: usize = (PLACE_BYTES - HEAD_BYTES) as usize;

/// What the answer of a hyper head counts for.
pub(in crate::actor) fn head_bytes<'a>(
    headers: impl Iterator<
        Item = (
            &'a hyper::header::HeaderName,
            &'a hyper::header::HeaderValue,
        ),
    >,
) -> u64 {
    HEAD_BYTES + fields(headers)
}

fn fields<'a>(
    headers: impl Iterator<
        Item = (
            &'a hyper::header::HeaderName,
            &'a hyper::header::HeaderValue,
        ),
    >,
) -> u64 {
    headers
        .map(|(name, value)| bytes(name.as_str().len() + value.len()))
        .sum()
}

/// What a frame of a body counts for.
pub(super) fn frame_bytes(frame: &Frame<bytes::Bytes>) -> u64 {
    match (frame.data_ref(), frame.trailers_ref()) {
        (Some(data), _) => bytes(data.len()),
        (None, Some(trailers)) => fields(trailers.iter()),
        (None, None) => 0,
    }
}

fn bytes(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// The words of an error, at most [`WORDS`] bytes of them (rule 11).
pub(in crate::actor) fn cut_words(words: &mut String) {
    if words.len() > WORDS {
        words.truncate(words.floor_char_boundary(WORDS));
        words.shrink_to_fit();
    }
}

/// An error that the guest answers, each text in it cut as [`cut_words`]
/// does: the guest made them, and they are held while it waits for room.
pub(in crate::actor) fn cut_code(mut code: ErrorCode) -> ErrorCode {
    let text = match &mut code {
        ErrorCode::DnsError(dns) => &mut dns.rcode,
        ErrorCode::TlsAlertReceived(alert) => &mut alert.alert_message,
        ErrorCode::HttpRequestHeaderSize(Some(field))
        | ErrorCode::HttpRequestTrailerSize(field)
        | ErrorCode::HttpResponseHeaderSize(field)
        | ErrorCode::HttpResponseTrailerSize(field) => &mut field.field_name,
        ErrorCode::HttpResponseTransferCoding(text)
        | ErrorCode::HttpResponseContentCoding(text)
        | ErrorCode::InternalError(text) => text,
        _ => return code,
    };
    if let Some(text) = text {
        cut_words(text);
    }
    code
}

#[derive(Debug)]
struct Answer {
    place: Option<Place>,
    /// Where the host's words for an event that failed without a place
    /// stand in the line, until their carrier waits for it.
    asked: Option<PlaceAsked>,
    /// What is held of it: its head or the words of its error, and its
    /// body.
    head: u64,
    body: u64,
    /// As the process's gauges were told.
    told: u64,
    /// The carrier has, or had, something of it.
    answered: bool,
    /// Its event runs, and did not leave for another actor.
    runs: bool,
    /// Its event ended, where its writes stood then: nothing that the event
    /// answered can speak of a later one.
    ended: Option<Position>,
    /// Its carrier ended: nobody takes anything more.
    over: bool,
}

impl Answer {
    /// Tells what is held, and gives back what the answer has and does not
    /// need.
    fn settle(&mut self) {
        let held = if self.over { 0 } else { self.head + self.body };
        Room::process().holds(self.told, held);
        self.told = held;
        if self.over || (self.place.is_some() && !self.answered && !self.runs) {
            self.place = None;
        }
        if let Some(place) = &mut self.place {
            place.settle(if self.runs {
                held.max(PLACE_BYTES)
            } else {
                held
            });
        }
    }

    /// Room for `want` bytes in all, if it has that or can have it now.
    fn has(&mut self, gate: &Gate, want: u64) -> bool {
        match &mut self.place {
            Some(place) => place.grow(want),
            None => {
                self.place = gate.try_place(want);
                self.place.is_some()
            }
        }
    }

    /// The carrier has `head` bytes of it now, for which there is room.
    fn takes(&mut self, head: u64) {
        debug_assert!(self.place.as_ref().is_some_and(|p| p.bytes() >= head));
        if !std::mem::replace(&mut self.answered, true) {
            Room::process().holds_answer(true);
        }
        self.head = head;
        self.settle();
    }

    /// Gives back all it has: who waits for room holds none (rule 7).
    fn gives_all(&mut self) {
        (self.head, self.body) = (0, 0);
        self.settle();
        self.place = None;
    }

    fn over(&mut self) {
        self.over = true;
        self.asked = None;
        (self.head, self.body) = (0, 0);
        if std::mem::replace(&mut self.answered, false) {
            Room::process().holds_answer(false);
        }
        self.settle();
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        self.over();
    }
}

/// The room of one event's answer.
#[derive(Debug, Clone)]
pub(crate) struct AnswerRoom {
    gate: Gate,
    answer: Arc<Mutex<Answer>>,
}

impl AnswerRoom {
    /// For an event that starts, or started and failed, with `place`.
    pub(in crate::actor) fn new(gate: Gate, place: Place) -> Self {
        Self {
            gate,
            answer: Arc::new(Mutex::new(Answer {
                place: Some(place),
                asked: None,
                head: 0,
                body: 0,
                told: 0,
                answered: false,
                runs: true,
                ended: None,
                over: false,
            })),
        }
    }

    pub(super) fn gate(&self) -> &Gate {
        &self.gate
    }

    fn answer(&self) -> MutexGuard<'_, Answer> {
        self.answer.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // The event's side.

    /// The event leaves for another actor, or for something that can reach
    /// one: it runs on without a place (rule 6).
    pub(in crate::actor) fn leaves(&self) {
        let mut answer = self.answer();
        if std::mem::replace(&mut answer.runs, false) {
            answer.settle();
        }
    }

    /// The event answers, with a head of `head` bytes, or (`None`) with an
    /// error whose words fit a place. Has room for it, or gives back what
    /// it has and says what to wait for (rules 3, 6 and 7).
    fn answers(&self, head: Option<u64>) -> Result<(), u64> {
        let mut answer = self.answer();
        if answer.over {
            return Ok(());
        }
        let want = head.unwrap_or(0).max(PLACE_BYTES);
        if !answer.has(&self.gate, want) {
            answer.gives_all();
            return Err(want);
        }
        answer.runs = true;
        if let Some(head) = head {
            answer.takes(head);
        }
        Ok(())
    }

    /// As [`Self::answers`], in `response-outparam.set`, where the event
    /// waits for room that is not free. `capture` is asked for meanwhile,
    /// as while a body stands: the event does not end, so the mailbox
    /// captures nothing.
    pub(in crate::actor) async fn room_to_answer(&self, head: Option<u64>, capture: impl Fn()) {
        let Err(want) = self.answers(head) else {
            return;
        };
        let at = if head.is_some() { "head" } else { "words" };
        let mut asked = std::pin::pin!(self.gate.ask_place(want, at));
        let place = loop {
            capture();
            tokio::select! {
                biased;
                place = &mut asked => break place,
                () = tokio::time::sleep(ASK_CAPTURE) => {}
            }
        };
        let mut answer = self.answer();
        if answer.over {
            return;
        }
        answer.place = Some(place);
        answer.runs = true;
        if let Some(head) = head {
            answer.takes(head);
        }
    }

    /// The event ended. Without an answer the host's `words` take its
    /// place; if it has none any more they stand in the line for one, before
    /// the actor's next event does.
    pub(in crate::actor) fn ended_without(&self, words: usize) {
        if !self.words(words) {
            self.answer().gives_all();
            let asked = self.gate.ask_place(PLACE_BYTES, "words");
            let mut answer = self.answer();
            if !answer.over {
                answer.asked = Some(asked);
            }
        }
    }

    fn ended(&self) {
        let mut answer = self.answer();
        answer.ended = Some(self.gate.position());
        answer.runs = false;
        answer.settle();
    }

    // The carrier's side.

    /// Has the words of an error, `words` bytes of them, in place of what
    /// it held, if there is room now.
    pub(in crate::actor) fn words(&self, words: usize) -> bool {
        let want = HEAD_BYTES + bytes(words);
        let mut answer = self.answer();
        if answer.over {
            return true;
        }
        if answer.asked.is_some() || !answer.has(&self.gate, want) {
            return false;
        }
        answer.body = 0;
        answer.takes(want);
        true
    }

    /// Waits for room for `words` bytes of an error, if it has none. Holds
    /// nothing while it waits.
    pub(super) async fn room_for_words(&self, words: usize) {
        if self.words(words) {
            return;
        }
        let asked = {
            let mut answer = self.answer();
            answer.gives_all();
            answer.asked.take()
        };
        let asked = asked.unwrap_or_else(|| self.gate.ask_place(PLACE_BYTES, "words"));
        let place = asked.await;
        let mut answer = self.answer();
        if !answer.over {
            answer.place = Some(place);
            answer.takes(HEAD_BYTES + bytes(words));
        }
    }

    /// Whether the body is at its own limit, or finds no room: another
    /// frame may not be read (rule 4). Otherwise there is room for one,
    /// until [`Self::settle`] or [`Self::reads`].
    pub(super) fn stands(&self) -> bool {
        let mut answer = self.answer();
        let want = answer.head + answer.body + FRAME_BYTES;
        answer.body + FRAME_BYTES > BODY_BYTES || !answer.has(&self.gate, want)
    }

    /// Gives back what was taken for a frame that is not there yet.
    pub(super) fn settle(&self) {
        self.answer().settle();
    }

    /// A frame of `frame` bytes was read. `false`, and nothing changed, if
    /// there is no room for it, nor any free now.
    pub(super) fn reads(&self, frame: u64) -> bool {
        let mut answer = self.answer();
        let want = answer.head + answer.body + frame;
        if answer.body + frame > BODY_BYTES || !answer.has(&self.gate, want) {
            return false;
        }
        answer.body += frame;
        answer.settle();
        true
    }

    /// The caller's side took `frame` bytes of the body, or they are
    /// dropped.
    pub(super) fn gave(&self, frame: u64) {
        let mut answer = self.answer();
        answer.body = answer.body.saturating_sub(frame);
        answer.settle();
    }

    /// The caller's side took the head.
    pub(super) fn gave_head(&self) {
        let mut answer = self.answer();
        answer.head = 0;
        answer.settle();
    }

    /// Whether the event ended.
    pub(super) fn event_ended(&self) -> bool {
        self.answer().ended.is_some()
    }

    /// The position of what the carrier takes of the answer now: that of the
    /// event's end at most. The carrier may look late, when later events of
    /// the actor have written. Asked under the lock that the event's end
    /// takes, so an event that did not end is still the actor's last.
    pub(super) fn position(&self) -> Position {
        let answer = self.answer();
        answer.ended.unwrap_or_else(|| self.gate.position())
    }
}

/// The event's side of its answer's room: dropped where the event ends,
/// however it does.
pub(in crate::actor) struct EventRoom(pub(in crate::actor) AnswerRoom);

impl Drop for EventRoom {
    fn drop(&mut self) {
        self.0.ended();
    }
}

/// The carrier's side: dropped where nothing of the answer is held any
/// more.
pub(super) struct Carrier(pub(super) AnswerRoom);

impl Drop for Carrier {
    fn drop(&mut self) {
        self.0.answer().over();
    }
}
