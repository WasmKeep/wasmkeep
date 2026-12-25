"""`GET /room/<question>?<name>`: what every SDK's client of a big room must
answer alike (crates/wasmkeep-server/tests/room_langs.rs asks)."""

from wasmkeep import room
from wasmkeep.room import Position, Publish


def at(p):
    return "-" if p is None else f"{p.e}.{p.n}"


def said(h):
    lost = f"{h.lost.e}.{h.lost.base}" if h.lost else "-"
    head = f"head {at(h.head)} lost {lost} reset {at(h.reset)} more {str(h.more).lower()}"
    return " | ".join([head] + [f"{at(m.position)} {m.id or '-'} {m.body}" for m in h.messages])


def publish(r, *messages):
    return " ".join(at(p) for p in r.publish(messages))


QUESTIONS = {
    "publish": lambda r: publish(r, Publish("plain", id="x"), Publish("\ufeffbody", id="\ufeffx")),
    "again": lambda r: publish(r, Publish("other", id="x"), "third"),
    "head": lambda r: said(r.history()),
    "history": lambda r: said(r.history(Position(1, 0))),
    "after": lambda r: said(r.history(Position(1, 1), 1)),
    "last": lambda r: said(r.history(last=1)),
    "elsewhere": lambda r: said(r.history(Position(9, 9))),
    "page": lambda r: r.history_json(Position(1, 2)).decode(),
    "empty": lambda r: publish(r),
    "nowhere": lambda r: said(room.Client("nobody/a").history()),
}


def answer(question, name):
    if question not in QUESTIONS:
        return "no such question"
    try:
        return QUESTIONS[question](room.Client(f"room/{name}"))
    except (room.RoomError, room.CallFailed) as e:
        return str(e)
