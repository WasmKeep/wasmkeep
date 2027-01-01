"""The client of a database kept by one actor (ADR 0029): an actor whose
SQLite database holds an app's tables, one writer, which runs the SQL that the
app's other actors send it.

The class that owns the tables is `db.wasm` of a release, or one in Rust or
TypeScript (`examples/db`, `examples/ts-db`); this module speaks its protocol (`/wasmkeep-db/v1`) over
`actors.call`, byte for byte as their own clients do:

```python
from wasmkeep import Actor, db

main = db.Client("db/main", migrations=[
    "CREATE TABLE todos (id INTEGER PRIMARY KEY, text TEXT NOT NULL)",
])

class App(Actor):
    def fetch(self, req):
        main.exec("INSERT INTO todos (text) VALUES (?1)", ["buy milk"])
        return main.query("SELECT id, text FROM todos").objects()
```

**SQL comes from your code, never from a client.** The database runs whatever
SQL its callers send. Never pass SQL text from a request to a `Client`, and
bind every value as a parameter (`?1`), never by formatting it into the SQL.
"""

import json as _json
import re as _re
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

from . import SqlValue
from ._call import CallFailed, call
from .directory import point
from .wire import lossy

__all__ = ["Client", "DbError", "Outcome", "Rows", "Statement", "exec_stmt", "query_stmt"]

_READ = "/wasmkeep-db/v1/read"
_WRITE = "/wasmkeep-db/v1/write"
_MIGRATE = "/wasmkeep-db/v1/migrate"
_SQL_KINDS = ("syntax", "constraint", "bind", "multiple-statements", "quota-exceeded", "not-allowed", "internal")


@dataclass(frozen=True)
class Statement:
    """One statement of a `batch` or a `read`: its SQL, the values bound to
    its placeholders (`?`, `?N`, `:name`) in order, and whether it answers its
    rows (a `SELECT`, or a write with `RETURNING`) or the number of rows it
    changed."""

    sql: str
    params: Sequence[SqlValue] = ()
    rows: bool = False


def query_stmt(sql: str, params: Sequence[SqlValue] = ()) -> Statement:
    """A statement answering its rows."""
    return Statement(sql, params, True)


def exec_stmt(sql: str, params: Sequence[SqlValue] = ()) -> Statement:
    """A statement answering the number of rows it changed."""
    return Statement(sql, params, False)


@dataclass(frozen=True)
class Rows:
    """The rows of a query: the columns' names, then one list of values per
    row, in column order."""

    columns: List[str]
    rows: List[List[SqlValue]]

    def __len__(self) -> int:
        return len(self.rows)

    def __iter__(self):
        return iter(self.rows)

    def objects(self) -> List[Dict[str, SqlValue]]:
        """The rows as dicts by column name (a repeated name keeps its last
        value: read `rows` for those)."""
        return [dict(zip(self.columns, row)) for row in self.rows]


# What one statement answered: its rows, or the number of rows it changed.
Outcome = Union[Rows, int]


class DbError(Exception):
    """Why a request to a database failed, as `kind`:

    - "sql": a statement failed in the database (`statement`, from 0; None
      when the transaction failed to begin or commit), with the host's
      `sql_kind`. Nothing of the request was kept;
    - "not-allowed": statement `statement` controls the transaction (`BEGIN`,
      `COMMIT`, ...), refused before anything ran;
    - "too-large": the request or its answer is over a limit;
    - "call": the call failed, the commit was kept locally but could not be
      made durable, or the database answered 200 with something that cannot be
      read. A write may then have been committed;
    - "refused": any other answer (`status`: 403 for a refused caller).
    """

    def __init__(
        self,
        kind: str,
        detail: str = "",
        *,
        sql_kind: Optional[str] = None,
        statement: Optional[int] = None,
        status: Optional[int] = None,
    ):
        if kind == "sql":
            where = "transaction" if statement is None else f"statement {statement}"
            message = f"{where}: {sql_kind} error: {detail}"
        elif kind == "not-allowed":
            message = f"statement {statement}: {detail}"
        elif kind == "too-large":
            message = f"too large: {detail}"
        elif kind == "call":
            message = detail
        else:
            message = f"database answered {status}: {detail}"
        super().__init__(message)
        self.kind = kind
        self.detail = detail
        self.sql_kind = sql_kind
        self.statement = statement
        self.status = status


def _bad_reply() -> DbError:
    """A 200 that cannot be read: it says that the statements ran, so it is no
    refusal."""
    return DbError("call", "database answered 200: malformed reply from database")


class Client:
    """Reaches one database actor. Cheap to create."""

    def __init__(self, address: str, migrations: Sequence[str] = ()):
        """The database at `address` (`class/name`, such as `db/main`). If the
        name comes from a request (one database per tenant), check it against
        the names you serve first.

        `migrations`: the schema, for a database whose class is `db.wasm` of a
        release: statements, in order. A request to a database that has not
        applied them all brings them first, and is then sent again. Only ever
        append to the list, and give the same one to every client of the
        database. A list that is a beginning of what is applied goes on, so old
        code works while a deploy rolls: a migration must leave the version
        before working."""
        self.address = address
        self._migrations = tuple(migrations)
        self._named = _named(self._migrations)

    def migrate(self) -> int:
        """Applies the migrations that the database lacks, each once and in its
        own durable transaction; how many. For a deploy step: a slow one is then
        in no user's request."""
        if not self._migrations:
            return 0
        try:
            status, reply = self._post(_MIGRATE, encode_list(self._migrations))
        except CallFailed as e:
            raise _migrate_failed(str(e)) from None
        return decode_migrated(status, reply)

    def _post(self, path: str, body: bytes) -> Tuple[int, bytes]:
        return call(self.address, "POST", path, {"content-type": "application/json"}, body)

    def query(self, sql: str, params: Sequence[SqlValue] = ()) -> Rows:
        """Runs one read; returns its rows. A read never changes the database:
        it runs in a transaction that is rolled back."""
        return self.read([query_stmt(sql, params)])[0]  # type: ignore[return-value]

    def exec(self, sql: str, params: Sequence[SqlValue] = ()) -> int:
        """Runs one write, durably; returns the number of rows it changed."""
        return self.batch([exec_stmt(sql, params)])[0]  # type: ignore[return-value]

    def batch(self, statements: Sequence[Statement]) -> List[Outcome]:
        """Runs `statements` in order in one transaction, committed durably
        once all succeed: all are kept, or none. One outcome per statement."""
        return self._send(_WRITE, statements)

    def read(self, statements: Sequence[Statement]) -> List[Outcome]:
        """Runs reads in order in one transaction, so they see the same data;
        it is rolled back, so nothing they do is kept."""
        return self._send(_READ, statements)

    def _send(self, path: str, statements: Sequence[Statement]) -> List[Outcome]:
        body = encode_request(statements, self._named)
        status, reply = self._ask(path, body)
        if self._named is None:
            return decode_reply(status, reply, statements)
        # Nothing ran: the migrations, then the same request.
        if status == 409 and _code(reply) == "migrate-first":
            self.migrate()
            status, reply = self._ask(path, body)
        try:
            return decode_reply(status, reply, statements)
        except DbError as e:
            raise _explained(reply, e) from None

    def _ask(self, path: str, body: bytes) -> Tuple[int, bytes]:
        try:
            return self._post(path, body)
        except CallFailed as e:
            raise DbError("call", str(e)) from None


# ---------------------------------------------------------------- the wire


def _real_text(v: float) -> str:
    """A real as JavaScript's `String` writes it, and -0 as `-0`."""
    if v != v:
        return "NaN"
    if v in (float("inf"), float("-inf")):
        return "Infinity" if v > 0 else "-Infinity"
    # `repr` has the shortest digits that read back, as JavaScript does; only
    # where it puts the point and the exponent is another.
    text = repr(v)
    sign, text = ("-", text[1:]) if text[0] == "-" else ("", text)
    mantissa, _, exponent = text.partition("e")
    whole, _, fraction = mantissa.partition(".")
    digits = (whole + fraction).lstrip("0")
    point = len(whole) + int(exponent or 0) - (len(whole + fraction) - len(digits))
    digits = digits.rstrip("0")
    if not digits:
        return sign + "0"
    if len(digits) <= point <= 21:
        return sign + digits + "0" * (point - len(digits))
    if 0 < point <= 21:
        return f"{sign}{digits[:point]}.{digits[point:]}"
    if -6 < point <= 0:
        return f"{sign}0.{'0' * -point}{digits}"
    rest = "." + digits[1:] if len(digits) > 1 else ""
    return f"{sign}{digits[0]}{rest}e{point - 1:+d}"


def _to_wire(v: SqlValue) -> Any:
    if v is None or isinstance(v, str):
        return v
    if isinstance(v, int):  # a bool too, as 1 or 0
        if not -(2**63) <= v < 2**63:
            raise ValueError(f"{v} does not fit 64 bits")
        return {"integer": str(int(v))}
    if isinstance(v, float):
        return {"real": _real_text(v)}
    if isinstance(v, (bytes, bytearray, memoryview)):
        return {"blob": bytes(v).hex()}
    raise TypeError(f"cannot bind {type(v).__name__} to SQL")


def _named(migrations: Sequence[str]) -> Optional[Dict[str, Any]]:
    """How a request names the list: its length and its digest. That is a chain
    over the exact bytes of each statement, against accidents and not attacks."""
    digest = ""
    for sql in migrations:
        digest = f"{point(f'{digest}:{sql}'):016x}"
    return {"count": len(migrations), "digest": digest} if migrations else None


def _json_bytes(j: Any) -> bytes:
    return _json.dumps(j, ensure_ascii=False, separators=(",", ":")).encode()


def encode_list(migrations: Sequence[str]) -> bytes:
    """What `migrate` sends."""
    return _json_bytes({"migrations": list(migrations)})


def encode_request(statements: Sequence[Statement], named: Optional[Dict[str, Any]] = None) -> bytes:
    """The request body for `statements`, by a client whose migrations are
    `named`. Text with a lone surrogate is a `ValueError`: it is not Unicode."""
    items = [{"sql": s.sql, "params": [_to_wire(p) for p in s.params], "rows": bool(s.rows)} for s in statements]
    return _json_bytes({"statements": items, **({"migrations": named} if named else {})})


_INTEGER = _re.compile(r"0|-?[1-9][0-9]*")
_REAL = _re.compile(r"-?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?")
_HEX = _re.compile(r"([0-9a-fA-F]{2})*")


class _Malformed(Exception):
    pass


def _need(ok: bool) -> None:
    if not ok:
        raise _Malformed


def _parsed(body: bytes) -> Any:
    """The body as JSON; `_Malformed` if it is not, or holds a lone
    surrogate."""

    def constant(_name: str) -> Any:
        raise _Malformed  # NaN and Infinity, which are not JSON

    try:
        parsed = _json.loads(body.decode(), parse_constant=constant)
        if b"\\u" in body:  # only an escape can write half of a pair
            _json.dumps(parsed, ensure_ascii=False).encode()
    except (ValueError, RecursionError):
        raise _Malformed from None
    return parsed


def _object(j: Any, keys: Sequence[str]) -> Dict[str, Any]:
    _need(isinstance(j, dict) and all(k in keys for k in j))
    return j


def _list(j: Any) -> List[Any]:
    _need(isinstance(j, list))
    return j


def _text(j: Any) -> str:
    _need(isinstance(j, str))
    return j


def _count(j: Any) -> int:
    """A whole number from 0 to 2^53 - 1."""
    _need(isinstance(j, (int, float)) and not isinstance(j, bool) and 0 <= j < 2**53 and j == int(j))
    return int(j)


def _from_wire(j: Any) -> SqlValue:
    if j is None or isinstance(j, str):
        return j
    _need(isinstance(j, dict) and len(j) == 1)
    [(tag, s)] = j.items()
    _need(isinstance(s, str))
    if tag == "integer":
        _need(len(s) <= 20 and _INTEGER.fullmatch(s) is not None)
        v = int(s)
        _need(-(2**63) <= v < 2**63)
        return v
    if tag == "real":
        _need(s in ("NaN", "Infinity", "-Infinity") or _REAL.fullmatch(s) is not None)
        return float(s)
    _need(tag == "blob" and _HEX.fullmatch(s) is not None)
    return bytes.fromhex(s)


def _outcome(j: Any, rows: bool) -> Outcome:
    if not rows:
        return _count(_object(j, ["changes"]).get("changes"))
    o = _object(j, ["columns", "rows"])
    columns = [_text(c) for c in _list(o.get("columns"))]
    values = []
    for row in _list(o.get("rows")):
        _need(len(_list(row)) == len(columns))
        values.append([_from_wire(v) for v in row])
    return Rows(columns, values)


def _error(status: int, body: bytes) -> DbError:
    j = _object(_parsed(body), ["error", "kind", "statement", "message"])
    message, code = _text(j.get("message")), _text(j.get("error"))
    statement = _count(j["statement"]) if "statement" in j else None
    if code == "sql":
        _need(j.get("kind") in _SQL_KINDS)
        return DbError("sql", message, sql_kind=j["kind"], statement=statement)
    if code == "not-allowed":
        _need(statement is not None)
        return DbError("not-allowed", message, statement=statement)
    if code == "too-large":
        return DbError("too-large", message)
    if code == "unknown-outcome":
        return DbError("call", message)
    return DbError("refused", message, status=status)


def decode_reply(status: int, body: bytes, statements: Sequence[Statement]) -> List[Outcome]:
    """What a database's answer to `statements` says; raises `DbError`."""
    if status != 200:
        try:
            error = _error(status, body)
        except _Malformed:
            error = DbError("refused", lossy(body), status=status)
        raise error
    try:
        results = _list(_object(_parsed(body), ["results"]).get("results"))
        _need(len(results) == len(statements))
        return [_outcome(r, s.rows) for r, s in zip(results, statements)]
    except _Malformed:
        raise _bad_reply() from None


def _code(body: bytes) -> Optional[str]:
    """The `error` of an answer that is one."""
    try:
        j = _parsed(body)
    except _Malformed:
        return None
    code = j.get("error") if isinstance(j, dict) else None
    return code if isinstance(code, str) else None


def _explained(body: bytes, e: DbError) -> DbError:
    """What a client with migrations says of an answer that a class of before
    them gives."""
    if e.kind != "refused" or _code(body) not in ("bad-request", "not-found"):
        return e
    hint = (
        "(a database class that is older than this client takes no migrations from it: "
        "deploy db.wasm of 0.21 or later, or leave them out of the client)"
    )
    return DbError("refused", f"{e.detail} {hint}", status=e.status)


def _migrate_failed(why: str) -> DbError:
    return DbError(
        "call",
        f"migrations: {why}. Nothing else of this request ran, and each migration is applied once: "
        "it is safe to send again",
    )


def decode_migrated(status: int, body: bytes) -> int:
    """How many migrations this call applied; raises `DbError`."""
    if status != 200:
        try:
            decode_reply(status, body, ())
        except DbError as e:
            raise _explained(body, e) from None
    try:
        j = _object(_parsed(body), ["applied", "count"])
        _count(j.get("count"))
        return _count(j.get("applied"))
    except _Malformed:
        raise _migrate_failed(str(_bad_reply())) from None
