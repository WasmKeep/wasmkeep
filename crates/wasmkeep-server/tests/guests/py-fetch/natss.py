"""`GET /nats/<question>?<name>`: what every SDK's NATS client must answer alike
(../nats-actor/src/langs.rs is the Rust one;
crates/wasmkeep-server/tests/connect_langs.rs asks)."""

from wasmkeep import nats


def yes(b):
    return "yes" if b else "no"


def dash(v):
    return "-" if v is None else v


def stream(subject, headers):
    a = nats.publish_to_stream("main", subject, "1", headers=headers)
    return f"{a.stream} {a.sequence} {str(a.duplicate).lower()}"


def publish(binding, subject, payload):
    nats.publish(binding, subject, payload)
    return "published"


def replied(r):
    return f"{r.text()} {r.header('x-langs') or 'nothing'}"


QUESTIONS = {
    "publish": lambda n: publish("main", f"{n}.heard", "1"),
    "stream": lambda n: stream(f"{n}.stream", {"Nats-Msg-Id": "k1"}),
    "stream-refused": lambda n: stream(f"{n}.stream", {"Nats-Expected-Last-Sequence": "9"}),
    "no-stream": lambda n: stream(f"{n}.none", None),
    "request": lambda n: replied(nats.request("main", f"{n}.echo", "hé", headers=[("X-Asked", "asked")])),
    "nobody": lambda n: replied(nats.request("main", f"{n}.nobody", "1")),
    "late": lambda n: replied(nats.request("main", f"{n}.silent", "1", timeout_ms=200)),
    "refused": lambda n: publish("main", "$SYS.no", "1"),
    "nowhere": lambda n: publish("nowhere", f"{n}.heard", "1"),
    "down": lambda n: publish("down", f"{n}.heard", "1"),
    "large": lambda n: publish("main", f"{n}.heard", bytes(1_500_000)),
}


def answer(question, name):
    if question not in QUESTIONS:
        return "no such question"
    try:
        return QUESTIONS[question](name)
    except nats.NatsError as e:
        codes = f"{dash(e.code)} {dash(e.err_code)}"
        return f"{e.kind} {codes} {yes(e.unknown_outcome)} {yes(e.safe_to_retry)}: {e}"
