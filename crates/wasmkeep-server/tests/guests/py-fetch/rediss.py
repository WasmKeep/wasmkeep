"""`GET /redis/<question>?<key>`: what every SDK's Redis client must answer alike
(../redis-actor/src/langs.rs is the Rust one;
crates/wasmkeep-server/tests/connect_langs.rs asks)."""

from wasmkeep import redis

SCRIPT = "return {1, redis.error_reply('ERR inner'), {'x', {}}, false}"


def yes(b):
    return "yes" if b else "no"


def said(v):
    if v is None:
        return "nil"
    if isinstance(v, redis.ReplyError):
        return f"error {v}"
    if isinstance(v, str):
        return f"status {v}"
    if isinstance(v, bytes):
        return f"bulk {v.hex()}"
    if isinstance(v, list):
        return f"[{', '.join(said(i) for i in v)}]"
    return f"integer {v}"


def several(replies):
    return " ; ".join(said(r) for r in replies)


def one(*args):
    return said(redis.command("main", args))


QUESTIONS = {
    "set": lambda k: one("SET", k, "déjà", "NX"),
    "get": lambda k: one("GET", k),
    "incr": lambda k: one("INCR", k),
    "count": lambda k: one("GET", f"{k}.n"),
    "script": lambda k: one("EVAL", SCRIPT, 0),
    "script-fails": lambda k: one("eval", "return redis.error_reply('MINE no')", 0),
    "refused": lambda k: one("BLPOP", k, 0),
    "nowhere": lambda k: said(redis.command("nowhere", ["GET", k])),
    "down": lambda k: said(redis.command("down", ["GET", k])),
    "large": lambda k: one("EVAL", "local t = {} for i = 1, 1000 do t[i] = i end return t", 0),
    "pipeline": lambda k: several(
        redis.pipeline(
            "main", [["SET", f"{k}.n", 40], ["INCRBY", f"{k}.n", 2], ["INCR", k], ["GET", "langs.missing"]]
        )
    ),
    "atomic": lambda k: several(redis.atomic("main", [["INCR", f"{k}.n"], ["EXPIRE", f"{k}.n", 60], ["INCR", k]])),
    "atomic-refused": lambda k: several(redis.atomic("main", [["INCR", f"{k}.n"], ["SET", f"{k}.n"]])),
}


def answer(question, key):
    if question not in QUESTIONS:
        return "no such question"
    try:
        return QUESTIONS[question](key)
    except redis.RedisError as e:
        return f"{e.kind} {yes(e.unknown_outcome)} {yes(e.safe_to_retry)}: {e}"
