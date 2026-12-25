"""The PostgreSQL module against the vectors every SDK reads
(crates/wasmkeep-sdk/src/pg): parameters, values, rows and errors; and what a
transaction does to the host's."""

import math
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import host_stub
from host_stub import Err


class _Case:
    """A case of a WIT variant, or a record: what it was made of."""

    def __init__(self, *values, **fields):
        self.made = values
        if values:
            self.value = values[0]
        self.__dict__.update(fields)

    def __eq__(self, other):
        return type(self) is type(other) and self.made == other.made


def case(name):
    return type(name, (_Case,), {})


# The bindings' names (`componentize-py bindings`, on the world `actor`).
_CASES = "Null Boolean Int16 Int32 Int64 Float32 Float64 Text Bytea Numeric Uuid Json Date Time Timestamp Timestamptz Other"
_host = host_stub._module("wit_world.imports.postgres", **{f"Value_{c}": case(f"Value_{c}") for c in _CASES.split()})
_host.Options = _host.Statement = _Case
_transactions = host_stub._module("wit_world.imports.postgres_transactions")

from wasmkeep import pg, pg_transactions  # noqa: E402

VECTORS = Path(__file__).parents[3] / "crates/wasmkeep-sdk/src/pg/"


def vectors(name):
    for line in (VECTORS / name).read_text(encoding="utf-8").splitlines():
        if line and not line.startswith("#"):
            yield line


def number(tag, text):
    if tag == "boolean":
        return text == "true"
    if tag in ("int16", "int32", "int64", "timestamptz"):
        return int(text)
    if tag in ("float32", "float64"):
        return float(text)
    if tag == "bytea":
        return bytes.fromhex(text)
    if tag == "other":
        oid, value = text.split(" ", 1)
        return (int(oid), value)
    return text


def wire(text):
    """A value as the vectors write it: its case, a space, its payload."""
    tag, _, rest = text.partition(" ")
    made = getattr(_host, "Value_" + tag.capitalize())
    return made() if tag == "null" else made(number(tag, rest))


NATIVE = {
    "bool": lambda s: s == "true",
    "int": int,
    "big": int,
    "float": float,
    "text": str,
    "bytes": bytes.fromhex,
    "none": lambda s: None,
    "int16": lambda s: pg.int16(int(s)),
    "int32": lambda s: pg.int32(int(s)),
    "float32": lambda s: pg.float32(float(s)),
    "float64": lambda s: pg.float64(int(s)),
    "numeric": pg.numeric,
    "uuid": pg.uuid,
    "json": pg.json,
    "date": pg.date,
    "time": pg.time,
    "timestamp": pg.timestamp,
    "timestamptz": lambda s: pg.timestamptz(int(s)),
}


class Vectors(unittest.TestCase):
    def test_parameters(self):
        for line in vectors("param-vectors.txt"):
            native, want = line.split("|", 1)
            name, _, rest = native.partition(" ")
            self.assertEqual(pg._to_wire(NATIVE[name](rest)), wire(want), line)

    def test_what_else_is_a_parameter(self):
        at = datetime(2026, 11, 14, 13, 5, 0, 123456, tzinfo=timezone(timedelta(hours=-5)))
        self.assertEqual(pg.timestamptz(at).val, 1794679500123456)
        self.assertEqual(pg.numeric(Decimal("12.50")).val, "12.50")
        self.assertEqual(pg.json({"a": [1]}).val, '{"a": [1]}')
        self.assertEqual(pg._to_wire(bytearray(b"a")), wire("bytea 61"))
        for bad in (2**63, -(2**63) - 1):
            self.assertRaises(ValueError, pg._to_wire, bad)
        self.assertRaises(ValueError, pg.timestamptz, datetime(2026, 11, 14))
        self.assertRaises(TypeError, pg._to_wire, object())

    def test_values(self):
        for line in vectors("value-vectors.txt"):
            value, kind, text = line.split("|", 2)
            got = pg._from_wire(wire(value))
            want = {
                "null": lambda s: None,
                "bool": lambda s: s == "true",
                "int": int,
                "float": float,
                "text": str,
                "bytes": bytes.fromhex,
            }[kind](text)
            self.assertIs(type(got), type(want), line)
            self.assertTrue(got == want or math.isnan(got) and math.isnan(want), line)

    def test_rows(self):
        for line in vectors("rows-vectors.txt"):
            columns, rows, row, column, want = line.split("|")
            raw = _Case(
                columns=[_Case(name=n, type_oid=int(oid)) for n, oid in (c.split(":") for c in columns.split(","))],
                values=[[wire(v) for v in r.split(";")] for r in rows.split("/")],
            )
            got = pg._rows(raw)
            found = None if want == "-" else pg._from_wire(wire(want))
            self.assertEqual(got.get(int(row), column), found, line)
            if want != "-":
                self.assertEqual(got.objects()[int(row)][column], found, line)

    def test_errors(self):
        none = {"-": None}
        kinds = {
            "not-allowed": "NotAllowed",
            "unavailable": "Unavailable",
            "timeout": "Timeout",
            "unknown-outcome": "UnknownOutcome",
            "too-large": "TooLarge",
        }
        for line in vectors("error-vectors.txt"):
            call, tag, text, state, statement, detail, kind, unknown, retry, said = line.split("|")
            if tag == "sql":
                at = None if statement == "-" else int(statement)
                raw = case("Error_Sql")(
                    _Case(sqlstate=state, message=text, statement=at, detail=none.get(detail, detail))
                )
            else:
                made = case("ConnectError_" + kinds[tag])
                raw = case("Error_Connect")(made() if text == "-" else made(text))
            e = pg._lifted(raw, call)
            self.assertEqual(
                (e.kind, e.unknown_outcome, e.safe_to_retry, str(e), e.sqlstate, e.sql_detail),
                (kind, unknown == "yes", retry == "yes", said, none.get(state, state), none.get(detail, detail)),
                line,
            )


class _Open:
    """A transaction of the host's: what was asked of it."""

    def __init__(self, fails=False):
        self.asked, self.fails = [], fails

    def _say(self, what):
        self.asked.append(what)
        if self.fails:
            raise Err(case("Error_Connect")(case("ConnectError_UnknownOutcome")("connection lost")))

    def exec(self, sql, params, options):
        self._say(sql)
        return 1

    def commit(self):
        self._say("commit")

    def rollback(self):
        self._say("rollback")

    def __exit__(self, *_):
        self.asked.append("drop")


class Transactions(unittest.TestCase):
    def begun(self, **how):
        raw = _Open(**how)
        _transactions.begin = lambda binding, options: raw
        return raw, pg_transactions.begin("main")

    def test_a_commit_lets_go_of_it_and_a_later_call_is_refused(self):
        raw, tx = self.begun()
        self.assertEqual(tx.exec("a"), 1)
        tx.commit()
        self.assertEqual(raw.asked, ["a", "commit", "drop"])
        for late in (tx.commit, tx.rollback, lambda: tx.exec("b"), lambda: tx.query("b")):
            with self.assertRaises(pg.PgError) as refused:
                late()
            self.assertEqual(str(refused.exception), "not allowed: the transaction is closed")
        tx.close()
        self.assertEqual(raw.asked, ["a", "commit", "drop"])

    def test_a_block_left_without_a_commit_drops_it(self):
        raw, tx = self.begun()
        with self.assertRaises(KeyError), tx:
            raise KeyError
        self.assertEqual(raw.asked, ["drop"])

    def test_a_commit_that_fails_says_so_and_lets_go(self):
        raw, tx = self.begun(fails=True)
        with self.assertRaises(pg.PgError) as lost, tx:
            tx.commit()
        self.assertTrue(lost.exception.unknown_outcome)
        self.assertEqual(raw.asked, ["commit", "drop"])


if __name__ == "__main__":
    unittest.main()
