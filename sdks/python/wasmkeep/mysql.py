"""MySQL and MariaDB through a binding the app declares (ADR 0032): one statement
(`query`, `exec`) or several in one transaction (`batch`) on a connection the
node keeps in a pool. The app names the binding (`[connections.main]` with
`kind = "mysql"` in `wasmkeep.toml`); the node holds the URL and its password,
and never hands them over.

```python
from wasmkeep import mysql

rows = mysql.query("main", "SELECT id, total FROM orders WHERE customer = ?", [customer])
for order in rows.objects():
    print(order["id"], order["total"])  # DECIMAL as exact text

# A write keyed by the caller's request: run again after an unknown outcome,
# it lands once.
done = mysql.exec(
    "main",
    "INSERT IGNORE INTO orders (`key`, customer, total) VALUES (?, ?, ?)",
    [key, customer, mysql.decimal("12.50")],
)
done.last_insert_id  # the AUTO_INCREMENT value, if one was generated
```

**What an error means** (`MysqlError`): `safe_to_retry` when nothing of the call
reached the server (`unavailable`); `unknown_outcome` when what it changes may
have been kept (`timeout`, `unknown-outcome`, and `too-large` on a single
statement). The host never sends a statement twice: a retry is the caller's,
and a write retried after an unknown outcome must be keyed (a unique key and
`INSERT IGNORE` or `ON DUPLICATE KEY UPDATE`), with a key that comes from the
caller's request, never from a counter in the actor's database.

A module of its own, never imported by `wasmkeep`: `python -m wasmkeep build`
gives a component `wasmkeep:connect/mysql` only when the app imports this
module. One that does is deployed only once every node of the app carries the
MySQL connector.
"""

import json as _json
from dataclasses import dataclass
from datetime import datetime as _datetime
from datetime import timezone as _timezone
from typing import Any, List, Optional, Sequence, Union

from ._connect import Rows, connect_error, describe, missing
from ._connect import host as _call

# As in wasmkeep/__init__.py: these exist only inside a component.
try:
    from wit_world.imports import mysql as _mysql
except ModuleNotFoundError as _missing:
    if _missing.name != "wit_world":
        raise
    from . import _Outside

    _mysql = _Outside()
except ImportError as _narrow:
    raise missing("mysql", "MySQL") from _narrow

__all__ = [
    "MYSQL_ERROR_KINDS",
    "Changed",
    "Column",
    "MysqlError",
    "Rows",
    "Statement",
    "Value",
    "batch",
    "date",
    "datetime",
    "decimal",
    "exec",
    "exec_stmt",
    "float32",
    "float64",
    "json",
    "query",
    "query_stmt",
    "time",
    "uint64",
]


@dataclass(frozen=True)
class Value:
    """A parameter with its type spelled out: what the functions below make."""

    # The WIT's case: uint64, decimal, datetime, ...
    tag: str
    val: Any = None


# A value read from a row: None; an int for every integer type (BOOLEAN is 0 or
# 1, YEAR too); a float for FLOAT and DOUBLE; bytes for binary strings, BIT and
# spatial values; and a str for every other type (DECIMAL as exact text, JSON,
# DATE, TIME, and DATETIME and TIMESTAMP in UTC, ISO 8601 without a zone).
MysqlValue = Union[None, int, float, str, bytes]

# A parameter: None (NULL), a bool (1 or 0), an int (BIGINT, unsigned past
# 2^63 - 1), a float (DOUBLE), a str, bytes, or a typed value
# (`decimal("12.50")`).
Param = Union[None, bool, int, float, str, bytes, bytearray, memoryview, Value]


@dataclass(frozen=True)
class Column:
    """A column: its name, and the type and flags MySQL sent (type 3 is INT, 253
    VARCHAR; flag 32 is UNSIGNED)."""

    name: str
    type_code: int
    flags: int


@dataclass(frozen=True)
class Changed:
    """What a statement that returns no rows did: the rows it matched, and the
    AUTO_INCREMENT value it generated, if any."""

    rows: int
    last_insert_id: Optional[int] = None


@dataclass(frozen=True)
class Statement:
    """One statement of a `batch`: whether it answers its rows, or what it
    changed."""

    sql: str
    params: Sequence[Param] = ()
    rows: bool = False


# The kinds of `MysqlError`.
MYSQL_ERROR_KINDS = ("sql", "not-allowed", "unavailable", "timeout", "unknown-outcome", "too-large")


class MysqlError(Exception):
    """Why a call failed (ADR 0032, section 10). `kind` is one of
    `MYSQL_ERROR_KINDS`:

    - `sql`: the server answered an error (`code`: 1062 for a duplicate key,
      `sqlstate`: `23000`, and `statement`, its index in a batch); in a `batch`
      nothing of it was kept. `detail` is the node's name for the codes, never
      the server's text, which goes to the node's log: match on the codes;
    - `not-allowed`: the binding does not exist, this class is not listed, it
      has no URL, or the statement was refused before anything was sent;
    - `unavailable`: no byte of the call can have reached the server: safe to
      retry (`safe_to_retry`);
    - `timeout`: the deadline passed after the call was sent: an unknown
      outcome;
    - `unknown-outcome`: the connection broke once a byte may have left;
    - `too-large`: the request or the answer passed a limit. In a `batch`
      nothing is kept; after `query` or `exec`, what the statement changed may
      have been kept.

    `unknown_outcome`: what the call changes may have been kept: run it again
    only if it is keyed."""

    def __init__(
        self,
        kind: str,
        detail: str = "",
        unknown_outcome: bool = False,
        *,
        code: Optional[int] = None,
        sqlstate: Optional[str] = None,
        statement: Optional[int] = None,
    ):
        if kind == "sql":
            at = "" if statement is None else f" at statement {statement}"
            text = f"sql {code} ({sqlstate}){at}: {detail}"
        elif kind == "timeout":
            text = "timeout: the call may have run"
        elif kind == "too-large":
            text = "too large: " + (
                "the statement may have run" if unknown_outcome else "nothing of the batch was kept"
            )
        else:
            text = describe(kind, detail)
        super().__init__(text)
        self.kind = kind
        self.detail = detail
        self.unknown_outcome = unknown_outcome
        self.code = code
        self.sqlstate = sqlstate
        self.statement = statement

    @property
    def safe_to_retry(self) -> bool:
        """Nothing of the call reached the server (`unavailable`): running it
        again cannot run it twice."""
        return self.kind == "unavailable"


def _lifted(e, call: str) -> MysqlError:
    """The WIT `error` as a `MysqlError`; `call`: query, exec or batch."""
    if type(e).__name__ == "Error_Sql":
        s = e.value
        return MysqlError("sql", s.message, code=s.code, sqlstate=s.sqlstate, statement=s.statement)
    kind, detail = connect_error(e.value)
    return MysqlError(kind, detail, kind in ("timeout", "unknown-outcome") or (kind == "too-large" and call != "batch"))


def _typed(v: Param) -> Value:
    if isinstance(v, Value):
        return v
    if v is None:
        return Value("null")
    if isinstance(v, bool):
        return Value("int64", int(v))
    if isinstance(v, int):
        if not -(2**63) <= v < 2**64:
            raise ValueError(f"not a BIGINT: {v}")
        return Value("int64" if v < 2**63 else "uint64", v)
    if isinstance(v, float):
        return Value("float64", v)
    if isinstance(v, str):
        return Value("text", v)
    if isinstance(v, (bytes, bytearray, memoryview)):
        return Value("bytes", bytes(v))
    raise TypeError(f"not a parameter: {type(v).__name__}")


def _to_wire(v: Param):
    t = _typed(v)
    case = getattr(_mysql, "Value_" + t.tag.capitalize())
    return case() if t.tag == "null" else case(t.val)


def _from_wire(v) -> MysqlValue:
    name = type(v).__name__
    if name == "Value_Null":
        return None
    return bytes(v.value) if name == "Value_Bytes" else v.value


def _rows(r) -> Rows:
    columns = [Column(c.name, c.type_code, c.flags) for c in r.columns]
    return Rows(columns, [[_from_wire(v) for v in row] for row in r.values])


def _changed(c) -> Changed:
    return Changed(c.rows, c.last_insert_id)


def query(binding: str, sql: str, params: Sequence[Param] = (), *, timeout_ms: Optional[int] = None) -> Rows:
    """One statement that returns rows (a `SELECT`). `timeout_ms`: 5,000 by
    default, never past the event's deadline. Raises a `MysqlError`."""
    values = [_to_wire(p) for p in params]
    return _rows(_call(_lifted, "query", _mysql.query, binding, sql, values, _mysql.Options(timeout_ms)))


def exec(binding: str, sql: str, params: Sequence[Param] = (), *, timeout_ms: Optional[int] = None) -> Changed:
    """One statement that returns no rows: the rows it matched, and the
    AUTO_INCREMENT value it generated, if any. Raises a `MysqlError`."""
    values = [_to_wire(p) for p in params]
    return _changed(_call(_lifted, "exec", _mysql.exec, binding, sql, values, _mysql.Options(timeout_ms)))


def batch(
    binding: str, statements: Sequence[Statement], *, timeout_ms: Optional[int] = None
) -> List[Union[Rows, Changed]]:
    """Several statements in one transaction, in order, with no code between
    them: all kept, or none (on InnoDB; a statement MySQL commits on its own is
    refused). One outcome per statement. At most 100 statements. Raises a
    `MysqlError`."""
    wire = [_mysql.Statement(s.sql, [_to_wire(p) for p in s.params], s.rows) for s in statements]
    outcomes = _call(_lifted, "batch", _mysql.batch, binding, wire, _mysql.Options(timeout_ms))
    return [_rows(o.value) if type(o).__name__ == "Outcome_Rows" else _changed(o.value) for o in outcomes]


def query_stmt(sql: str, params: Sequence[Param] = ()) -> Statement:
    """A statement of a `batch` answering its rows."""
    return Statement(sql, params, True)


def exec_stmt(sql: str, params: Sequence[Param] = ()) -> Statement:
    """A statement of a `batch` answering what it changed."""
    return Statement(sql, params, False)


# Typed values: a parameter whose type a plain Python value does not say.


def uint64(v: int) -> Value:
    """An unsigned `BIGINT`."""
    if not 0 <= v < 2**64:
        raise ValueError(f"not an unsigned BIGINT: {v}")
    return Value("uint64", v)


def float32(v: float) -> Value:
    """`FLOAT`."""
    return Value("float32", float(v))


def float64(v: float) -> Value:
    """`DOUBLE`, even for a whole number."""
    return Value("float64", float(v))


def decimal(v: Any) -> Value:
    """`DECIMAL`: exact decimal text (`"-12.50"`), or a `Decimal`."""
    return Value("decimal", str(v))


def json(v: Any) -> Value:
    """`JSON`: a str as it is, anything else through `json.dumps`."""
    return Value("json", v if isinstance(v, str) else _json.dumps(v))


def date(v: Any) -> Value:
    """`DATE`: `2026-11-14`, or a `datetime.date`."""
    return Value("date", str(v))


def time(v: str) -> Value:
    """`TIME`, a duration (`13:05:00.25`, `-838:59:59`)."""
    return Value("time", str(v))


def datetime(v: Union[str, _datetime]) -> Value:
    """`DATETIME` or `TIMESTAMP`: ISO 8601 text without a zone, read as UTC, or
    a `datetime` (one with a time zone is taken to UTC)."""
    if isinstance(v, _datetime):
        v = (v if v.tzinfo is None else v.astimezone(_timezone.utc).replace(tzinfo=None)).isoformat()
    return Value("datetime", v)
