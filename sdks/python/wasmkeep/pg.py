"""PostgreSQL through a binding the app declares (ADR 0032): one statement
(`query`, `exec`) or several in one transaction (`batch`) on a connection the
node keeps in a pool. The app names the binding (`[connections.main]` in
`wasmkeep.toml`); the node holds the URL and its password, and never hands
them over.

```python
from wasmkeep import pg

rows = pg.query("main", "SELECT id, total FROM orders WHERE customer = $1", [customer])
for order in rows.objects():
    print(order["id"], order["total"])  # numeric as exact text

# A write keyed by the caller's request: run again after an unknown outcome,
# it lands once.
pg.exec(
    "main",
    "INSERT INTO orders (key, customer, total) VALUES ($1, $2, $3) ON CONFLICT (key) DO NOTHING",
    [key, customer, pg.numeric("12.50")],
)
```

**What an error means** (`PgError`): `safe_to_retry` when nothing of the call
reached the server (`unavailable`); `unknown_outcome` when what it changes may
have been kept (`timeout`, `unknown-outcome`, and `too-large` on a single
statement). The host never sends a statement twice: a retry is the caller's,
and a write retried after an unknown outcome must be keyed (a unique column and
`ON CONFLICT DO NOTHING`), with a key that comes from the caller's request,
never from a counter in the actor's database. Every statement of a retried
`batch` must be keyed.

Transactions across calls are `wasmkeep.pg_transactions`, a module of its own.

A module of its own, never imported by `wasmkeep`: `python -m wasmkeep build`
gives a component `wasmkeep:connect` only when the app imports this module. One
that does is deployed only once every node of the app carries connectors.
"""

import json as _json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Union

from . import Err

# As in wasmkeep/__init__.py: these exist only inside a component.
try:
    from wit_world.imports import postgres as _pg
except ModuleNotFoundError as _missing:
    if _missing.name != "wit_world":
        raise
    from . import _Outside

    _pg = _Outside()
except ImportError as _narrow:
    raise ImportError(
        "wasmkeep: this component was built without PostgreSQL: import wasmkeep.pg "
        "by its name in the app's own modules, where `python -m wasmkeep build` sees it"
    ) from _narrow

__all__ = [
    "PG_ERROR_KINDS",
    "Column",
    "PgError",
    "Rows",
    "Statement",
    "Value",
    "batch",
    "date",
    "exec",
    "exec_stmt",
    "float32",
    "float64",
    "int16",
    "int32",
    "json",
    "numeric",
    "query",
    "query_stmt",
    "time",
    "timestamp",
    "timestamptz",
    "uuid",
]


@dataclass(frozen=True)
class Value:
    """A parameter with its type spelled out: what the functions below make."""

    # The WIT's case: int16, numeric, uuid, ...
    tag: str
    val: Any = None


# A value read from a row: None; a bool; an int for int2, int4, int8, and for
# timestamptz (microseconds since the Unix epoch, UTC); a float for float4 and
# float8; bytes for bytea; and a str for every other type (numeric as exact
# text, uuid, json, date, time, timestamp, and a type with no case of its own,
# as Postgres writes it).
PgValue = Union[None, bool, int, float, str, bytes]

# A parameter: None (NULL), a bool, an int (int8), a float (float8), a str
# (text: Postgres casts it where the statement says, `$1::inet`), bytes
# (bytea), or a typed value (`numeric("12.50")`).
Param = Union[PgValue, bytearray, memoryview, Value]


@dataclass(frozen=True)
class Column:
    """A column: its name and the type OID Postgres sent."""

    name: str
    type_oid: int


@dataclass(frozen=True)
class Rows:
    """The rows of a query: the columns, then one list of values per row, in
    column order."""

    columns: List[Column]
    rows: List[List[PgValue]]

    def __len__(self) -> int:
        return len(self.rows)

    def __iter__(self):
        return iter(self.rows)

    def column(self, name: str) -> Optional[int]:
        """The index of the first column of this name, or None."""
        for i, c in enumerate(self.columns):
            if c.name == name:
                return i
        return None

    def get(self, row: int, name: str) -> PgValue:
        """The value at `row` in the first column named `name`; None too when
        there is no such row or column."""
        i = self.column(name)
        return None if i is None or not 0 <= row < len(self.rows) else self.rows[row][i]

    def objects(self) -> List[Dict[str, PgValue]]:
        """The rows as dicts by column name (a repeated name keeps its first
        value, as `get` does)."""
        out = []
        for row in self.rows:
            o: Dict[str, PgValue] = {}
            for c, v in zip(self.columns, row):
                o.setdefault(c.name, v)
            out.append(o)
        return out


@dataclass(frozen=True)
class Statement:
    """One statement of a `batch`: whether it answers its rows, or the number
    of rows it changed."""

    sql: str
    params: Sequence[Param] = ()
    rows: bool = False


# The kinds of `PgError`.
PG_ERROR_KINDS = ("sql", "not-allowed", "unavailable", "timeout", "unknown-outcome", "too-large")


class PgError(Exception):
    """Why a call failed (ADR 0032, section 10). `kind` is one of
    `PG_ERROR_KINDS`:

    - `sql`: the server answered an error (`sqlstate`: `23505` for a unique
      violation, and `statement`, its index in a batch); nothing of the
      statement or the batch was kept. `detail` is the node's name for the
      SQLSTATE, never the server's text, which goes to the node's log: match on
      `sqlstate`;
    - `not-allowed`: the binding does not exist, this class is not listed, it
      has no URL, or the statement was refused before anything was sent;
    - `unavailable`: no byte of the call can have reached the server: safe to
      retry (`safe_to_retry`);
    - `timeout`: the deadline passed after the call was sent: an unknown
      outcome;
    - `unknown-outcome`: the connection broke once a byte may have left;
    - `too-large`: the request or the answer passed a limit. In a `batch` or a
      transaction nothing is kept; after `query` or `exec`, what the statement
      changed may have been kept.

    `unknown_outcome`: what the call changes may have been kept: run it again
    only if it is keyed."""

    def __init__(
        self,
        kind: str,
        detail: str = "",
        unknown_outcome: bool = False,
        *,
        sqlstate: Optional[str] = None,
        statement: Optional[int] = None,
        sql_detail: Optional[str] = None,
    ):
        super().__init__(_describe(kind, detail, unknown_outcome, sqlstate, statement))
        self.kind = kind
        self.detail = detail
        self.unknown_outcome = unknown_outcome
        self.sqlstate = sqlstate
        self.statement = statement
        self.sql_detail = sql_detail

    @property
    def safe_to_retry(self) -> bool:
        """Nothing of the call reached the server (`unavailable`): running it
        again cannot run it twice."""
        return self.kind == "unavailable"


def _describe(kind, detail, kept, sqlstate, statement):
    if kind == "sql":
        at = "" if statement is None else f" at statement {statement}"
        return f"sql {sqlstate}{at}: {detail}"
    if kind == "timeout":
        return "timeout: the call may have run"
    if kind == "too-large":
        return "too large: the statement may have run" if kept else "too large: nothing of the batch was kept"
    words = {"not-allowed": "not allowed", "unknown-outcome": "unknown outcome"}.get(kind, kind)
    return f"{words}: {detail}" if detail else words


_CONNECT_KINDS = {
    "ConnectError_NotAllowed": "not-allowed",
    "ConnectError_Unavailable": "unavailable",
    "ConnectError_Timeout": "timeout",
    "ConnectError_UnknownOutcome": "unknown-outcome",
    "ConnectError_TooLarge": "too-large",
}


def _lifted(e, call: str) -> PgError:
    """The WIT `error` as a `PgError`; `call`: query, exec, batch or
    transaction."""
    if type(e).__name__ == "Error_Sql":
        s = e.value
        return PgError("sql", s.message, sqlstate=s.sqlstate, statement=s.statement, sql_detail=s.detail)
    c = e.value
    kind = _CONNECT_KINDS.get(type(c).__name__, "unknown-outcome")
    unknown = kind in ("timeout", "unknown-outcome") or (kind == "too-large" and call in ("query", "exec"))
    return PgError(kind, getattr(c, "value", ""), unknown)


def _host(call: str, f, *args):
    try:
        return f(*args)
    except Err as e:
        raise _lifted(e.value, call) from None


_CASES = {
    "null": "Value_Null",
    "boolean": "Value_Boolean",
    "int16": "Value_Int16",
    "int32": "Value_Int32",
    "int64": "Value_Int64",
    "float32": "Value_Float32",
    "float64": "Value_Float64",
    "text": "Value_Text",
    "bytea": "Value_Bytea",
    "numeric": "Value_Numeric",
    "uuid": "Value_Uuid",
    "json": "Value_Json",
    "date": "Value_Date",
    "time": "Value_Time",
    "timestamp": "Value_Timestamp",
    "timestamptz": "Value_Timestamptz",
    "other": "Value_Other",
}


def _typed(v: Param) -> Value:
    if isinstance(v, Value):
        return v
    if v is None:
        return Value("null")
    if isinstance(v, bool):
        return Value("boolean", v)
    if isinstance(v, int):
        if not -(2**63) <= v < 2**63:
            raise ValueError(f"not an int8: {v}")
        return Value("int64", v)
    if isinstance(v, float):
        return Value("float64", v)
    if isinstance(v, str):
        return Value("text", v)
    if isinstance(v, (bytes, bytearray, memoryview)):
        return Value("bytea", bytes(v))
    raise TypeError(f"not a parameter: {type(v).__name__}")


def _to_wire(v: Param):
    t = _typed(v)
    case = getattr(_pg, _CASES[t.tag])
    return case() if t.tag == "null" else case(t.val)


def _from_wire(v) -> PgValue:
    name = type(v).__name__
    if name == "Value_Null":
        return None
    if name == "Value_Other":
        return v.value[1]
    return bytes(v.value) if name == "Value_Bytea" else v.value


def _rows(r) -> Rows:
    return Rows([Column(c.name, c.type_oid) for c in r.columns], [[_from_wire(v) for v in row] for row in r.values])


def query(binding: str, sql: str, params: Sequence[Param] = (), *, timeout_ms: Optional[int] = None) -> Rows:
    """One statement that returns rows (a `SELECT`, or a write with
    `RETURNING`). `timeout_ms`: 5,000 by default, never past the event's
    deadline. Raises a `PgError`."""
    values = [_to_wire(p) for p in params]
    return _rows(_host("query", _pg.query, binding, sql, values, _pg.Options(timeout_ms)))


def exec(binding: str, sql: str, params: Sequence[Param] = (), *, timeout_ms: Optional[int] = None) -> int:
    """One statement that returns no rows; returns the number of rows it
    changed. Raises a `PgError`."""
    values = [_to_wire(p) for p in params]
    return _host("exec", _pg.exec, binding, sql, values, _pg.Options(timeout_ms))


def batch(binding: str, statements: Sequence[Statement], *, timeout_ms: Optional[int] = None) -> List[Union[Rows, int]]:
    """Several statements in one transaction, in order, with no code between
    them: all kept, or none. One outcome per statement: its `Rows`, or the
    number of rows it changed. At most 100 statements. Raises a `PgError`."""
    wire = [_pg.Statement(s.sql, [_to_wire(p) for p in s.params], s.rows) for s in statements]
    outcomes = _host("batch", _pg.batch, binding, wire, _pg.Options(timeout_ms))
    return [_rows(o.value) if type(o).__name__ == "Outcome_Rows" else o.value for o in outcomes]


def query_stmt(sql: str, params: Sequence[Param] = ()) -> Statement:
    """A statement of a `batch` answering its rows."""
    return Statement(sql, params, True)


def exec_stmt(sql: str, params: Sequence[Param] = ()) -> Statement:
    """A statement of a `batch` answering the number of rows it changed."""
    return Statement(sql, params, False)


# Typed values: a parameter whose type a plain Python value does not say.


def int16(v: int) -> Value:
    """`int2`."""
    return Value("int16", v)


def int32(v: int) -> Value:
    """`int4`."""
    return Value("int32", v)


def float32(v: float) -> Value:
    """`float4`."""
    return Value("float32", float(v))


def float64(v: float) -> Value:
    """`float8`, even for a whole number."""
    return Value("float64", float(v))


def numeric(v: Any) -> Value:
    """`numeric`: exact decimal text (`"-12.50"`, `"NaN"`), or a `Decimal`."""
    return Value("numeric", str(v))


def uuid(v: Any) -> Value:
    """`uuid`: text, or a `uuid.UUID`."""
    return Value("uuid", str(v))


def json(v: Any) -> Value:
    """`json` or `jsonb`: a str as it is, anything else through
    `json.dumps`."""
    return Value("json", v if isinstance(v, str) else _json.dumps(v))


def date(v: Any) -> Value:
    """`date`: ISO 8601 (`2026-11-14`), or a `datetime.date`."""
    return Value("date", str(v))


def time(v: Any) -> Value:
    """`time`: ISO 8601 (`13:05:00.25`), or a `datetime.time`."""
    return Value("time", str(v))


def timestamp(v: Any) -> Value:
    """`timestamp` (without time zone): ISO 8601, or a naive `datetime`."""
    return Value("timestamp", str(v))


def timestamptz(v: Union[int, datetime]) -> Value:
    """`timestamptz`: microseconds since the Unix epoch, or a `datetime` with
    a time zone."""
    if isinstance(v, datetime):
        if v.tzinfo is None:
            raise ValueError("timestamptz: this datetime has no time zone")
        v = (v - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)
    return Value("timestamptz", v)
