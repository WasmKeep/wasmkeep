"""Named steps for workflow.wasm. Use Step.key for outside effects."""

from dataclasses import dataclass

from . import Response, actors, caller, storage
from .wire import Reader, Writer

_LIMIT = 133120
_NAME, _KEY, _INPUT, _EVENT = 128, 128, 65536, 4096
_HEADER = "x-wasmkeep-steps"
_LIMITS = f"1;frame={_LIMIT};name={_NAME};key={_KEY};input={_INPUT};event={_EVENT}"
_RUN = "/wasmkeep-steps/v1/run"
_DELETE = "/wasmkeep-steps/v1/delete"


@dataclass(frozen=True)
class Step:
    definition: str
    position: int
    name: str
    key: str
    input: bytes
    signal: str  # "none", "event" or "timeout"
    payload: bytes = b""


@dataclass(frozen=True)
class Next:
    name: str
    input: bytes


@dataclass(frozen=True)
class Move:
    tag: str
    result: bytes = b""
    target: Next | None = None
    ms: int = 0
    event: str = ""
    error: str = ""


def next(result: bytes, target: Next) -> Move:
    return Move("next", result, target)


def sleep(result: bytes, target: Next, delay_ms: int) -> Move:
    return Move("sleep", result, target, delay_ms)


def wait(result: bytes, target: Next, event: str, timeout_ms: int) -> Move:
    return Move("wait", result, target, timeout_ms, event)


def done(output: bytes) -> Move:
    return Move("done", output)


def retry(error: str, exhausted: Next | None = None) -> Move:
    return Move("retry", target=exhausted, error=error)


def fail(error: str) -> Move:
    return Move("fail", error=error)


def _text(b, limit):
    if not b or len(b) > limit or b"\n" in b or b"\0" in b:
        raise ValueError
    return b.decode()


def _name(r):
    return _text(r.bytes(), _NAME)


def _data(r, limit=65536):
    b = r.bytes()
    if b is None or len(b) > limit:
        raise ValueError
    return b


def _decode(body):
    r = Reader(body)
    try:
        definition, pos, name, key = _name(r), r.u64(), _name(r), _text(r.bytes(), _KEY)
        run, _, suffix = key.rpartition("-")
        if pos is None or not run or suffix != str(pos):
            return None
        data, signal = _data(r, _INPUT), r.u64()
        if signal not in (0, 1, 2):
            return None
        payload = _data(r, _EVENT) if signal == 1 else b""
        if r.is_empty():
            return Step(definition, pos, name, key, data, ("none", "event", "timeout")[signal], payload)
    except ValueError:
        pass
    return None


def _valid(body, saved=False):
    r = Reader(body)
    try:
        tag = r.bytes()
        if tag in (b"fail", b"retry"):
            if not _data(r, 1024).decode():
                return False
            if tag == b"retry":
                flag = r.u64()
                if saved or flag not in (0, 1):
                    return False
                if flag:
                    _name(r)
                    _data(r)
        elif tag in (b"next", b"sleep", b"wait", b"done"):
            _data(r)
            if tag != b"done":
                _name(r)
                _data(r)
            if tag == b"wait":
                _name(r)
            if tag in (b"sleep", b"wait"):
                ms = r.u64()
                if ms is None or ms > 31536000000:
                    return False
        else:
            return False
        return r.is_empty()
    except ValueError:
        return False


def _encode(move):
    try:
        w = Writer().bytes(move.tag.encode())
        if move.tag in ("retry", "fail"):
            w.bytes(move.error.encode())
            if move.tag == "retry":
                w.u64(int(move.target is not None))
        else:
            w.bytes(move.result)
        if move.target is not None:
            w.bytes(move.target.name.encode()).bytes(move.target.input)
        if move.tag == "wait":
            w.bytes(move.event.encode())
        if move.tag in ("wait", "sleep"):
            w.u64(move.ms)
        body = w.finish()
        return body if _valid(body) else None
    except (TypeError, ValueError, AttributeError, OverflowError):
        return None


def init_handler():
    """Call in the dedicated handler actor's init."""
    if storage.query("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('wasmkeep_wf','wasmkeep_steps')"):
        raise ValueError("found a replay workflow or a different workflow role. Use a dedicated class")
    storage.exec("CREATE TABLE IF NOT EXISTS wasmkeep_schema (pattern TEXT PRIMARY KEY, version INTEGER NOT NULL)")
    storage.exec("INSERT OR IGNORE INTO wasmkeep_schema VALUES ('workflow.handler',1)")
    if storage.query("SELECT version FROM wasmkeep_schema WHERE pattern='workflow.handler' AND version IS NOT 1"):
        raise ValueError("unknown workflow.handler schema")
    storage.exec("CREATE TABLE IF NOT EXISTS wasmkeep_step_reply (key TEXT PRIMARY KEY, form INTEGER NOT NULL, request BLOB NOT NULL, reply BLOB NOT NULL)")
    if storage.query(_CHECK)[0]["n"] != 4:
        raise ValueError("invalid workflow.handler schema")


_CHECK = """SELECT count(*) AS n FROM pragma_table_info('wasmkeep_step_reply')
WHERE (name,upper(type)) IN (('key','TEXT'),('form','INTEGER'),('request','BLOB'),('reply','BLOB'))"""


def _ok(body):
    return Response(body, 200, {"content-type": "application/octet-stream"})


def _check_forms():
    if storage.query("SELECT 1 FROM wasmkeep_step_reply WHERE form IS NOT 1 LIMIT 1"):
        raise ValueError("unknown workflow row form")


def _run(body, work):
    step = _decode(body)
    if step is None:
        return Response("invalid step", 400)
    _check_forms()
    rows = storage.query("SELECT request, reply FROM wasmkeep_step_reply WHERE key=?", step.key)
    if rows:
        row = rows[0]
        if row["request"] != body:
            return Response("same key with different work", 409)
        if not isinstance(row["reply"], bytes) or not _valid(row["reply"], saved=True):
            raise ValueError("invalid saved step reply")
        return _ok(row["reply"])

    storage.exec("BEGIN")
    committed = False
    try:
        try:
            move = work(step)
        except BaseException as exc:
            try:
                text = str(exc).encode(errors="replace")[:1024].decode(errors="ignore")
            except BaseException:
                text = ""
            move = retry(text or "handler failed")
        if move is None:
            return Response("no handler for this definition and step", 404)
        reply = _encode(move)
        if reply is None:
            return Response("invalid or oversized step reply", 422)
        if move.tag != "retry":
            storage.exec("INSERT INTO wasmkeep_step_reply (key,form,request,reply) VALUES (?,1,?,?)",
                         step.key, body, reply)
            storage.exec_durable("COMMIT")
            committed = True
        return _ok(reply)
    finally:
        if not committed:
            storage.exec("ROLLBACK")


def handle(engine, req, work):
    """Run work(step) in one transaction. Return None for an unknown step."""
    try:
        response = _handle(engine, req, work)
    except Exception as exc:
        response = Response(str(exc), 500)
    response.headers[_HEADER] = _LIMITS
    return response


def _refuse(message, status):
    if not storage.query("SELECT 1 FROM wasmkeep_step_reply LIMIT 1"):
        storage.delete_self()
    return Response(message, status)


def _handle(engine, req, work):
    origin = caller(req)
    if (origin.kind != "actor" or origin.address.class_name != engine
            or origin.address.name != actors.self_address().name):
        return _refuse("step caller refused", 403)
    if req.method != "POST" or req.path not in (_RUN, _DELETE):
        return _refuse("unknown step route", 404)
    try:
        body = req.bytes(_LIMIT)
    except Exception:
        return Response("incomplete body", 400)
    if body is None:
        return Response("body exceeds 133120 bytes", 413)
    if req.path == _RUN:
        return _run(body, work)
    try:
        run = _text(body, _KEY - 2)
    except ValueError:
        return Response("invalid run id", 400)
    _check_forms()
    other = storage.query("SELECT 1 FROM wasmkeep_step_reply WHERE rtrim(key,'0123456789') IS NOT ? || '-' LIMIT 1", run)
    if not other:
        storage.delete_self_durable()
    return _ok(b"")
