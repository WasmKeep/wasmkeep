"""The database client: its wire against the vectors that every SDK reads
(crates/wasmkeep-sdk/src/db/wire-vectors.txt), and its calls."""

import math
import struct
import unittest
from pathlib import Path

from host_stub import Response, install

from wasmkeep import db

SOURCE = Path(__file__).parents[3] / "crates/wasmkeep-sdk/src"


def lines(name):
    return [l for l in (SOURCE / name).read_text().split("\n") if l and not l.startswith("#")]


def real(bits):
    return struct.unpack(">d", bytes.fromhex(bits))[0]


def value(s):
    if s == "null":
        return None
    tag, v = s.split(":")
    return {"int": int, "real": real, "text": lambda h: bytes.fromhex(h).decode(), "blob": bytes.fromhex}[tag](v)


def spelled(v):
    if v is None:
        return "null"
    if isinstance(v, int):
        return f"int:{v}"
    if isinstance(v, float):
        return f"real:{'7ff8000000000000' if math.isnan(v) else struct.pack('>d', v).hex()}"
    return f"text:{v.encode().hex()}" if isinstance(v, str) else f"blob:{v.hex()}"


def statement(s):
    kind, values, sql = s.split(" ", 2)
    return db.Statement(sql, [] if values == "-" else [value(v) for v in values.split(",")], kind == "query")


def outcome(o):
    if isinstance(o, int):
        return f"changes {o}"
    columns = ",".join(c.encode().hex() for c in o.columns)
    return " ".join(["rows", columns or "-", *(",".join(map(spelled, row)) for row in o)])


def result(status, body, asked):
    statements = [db.Statement("x", (), a == "query") for a in asked.split(",") if a != "-"]
    try:
        return " ;; ".join(map(outcome, db.decode_reply(status, body, statements)))
    except db.DbError as e:
        at = "-" if e.statement is None else e.statement
        return f"error {e.kind} {e.sql_kind or '-'} {at} {e}"


class Wire(unittest.TestCase):
    def test_the_wire_is_the_one_of_every_sdk(self):
        vectors = lines("db/wire-vectors.txt")
        self.assertGreater(len(vectors), 170)
        for line in vectors:
            with self.subTest(line):
                what, *f = line.split("|")
                if what == "request":
                    statements = [statement(s) for s in f[0].split(" ;; ") if s]
                    self.assertEqual(db.encode_request(statements).decode(), f[1])
                else:
                    status, asked, body, want = f
                    raw = bytes.fromhex(body[4:]) if body.startswith("hex:") else body.encode()
                    self.assertEqual(result(int(status), raw, asked), want)

    def test_digits_read_back_as_the_same_double(self):
        for line in lines("real-vectors.txt"):
            bits, digits, _ = line.split("|")
            for v, want in ((real(bits), digits), (-real(bits), f"-{digits}")):
                sent = db.encode_request([db.exec_stmt("x", [v])]).decode()
                self.assertIn(f'"params":[{{"real":"{want}"}}]', sent)

    def test_what_a_parameter_can_be(self):
        sent = db.encode_request([db.exec_stmt("x", [True, False, bytearray(b"\0"), memoryview(b"\xff")])]).decode()
        self.assertIn('[{"integer":"1"},{"integer":"0"},{"blob":"00"},{"blob":"ff"}]', sent)
        for bad, error in ((2**63, ValueError), (-(2**63) - 1, ValueError), ("\ud800", ValueError), ([], TypeError)):
            with self.subTest(bad), self.assertRaises(error):
                db.encode_request([db.exec_stmt("x", [bad])])


class Client(unittest.TestCase):
    def test_calls_go_to_the_databases_address(self):
        calls = []
        answers = [
            b'{"results":[{"columns":["n","n"],"rows":[[{"integer":"1"},"a"]]}]}',
            b'{"results":[{"changes":2}]}',
            b'{"results":[{"changes":2},{"columns":["n"],"rows":[]}]}',
            b'{"results":[{"columns":["n"],"rows":[]}]}',
        ]

        def host(address, request):
            calls.append((address, request.method, request.path, list(request.headers), bytes(request.body)))
            return Response(200, answers[len(calls) - 1])

        install(host)
        main = db.Client("db/main")
        rows = main.query("SELECT ?1", [1])
        self.assertEqual((rows.columns, rows.rows, len(rows)), (["n", "n"], [[1, "a"]], 1))
        self.assertEqual(rows.objects(), [{"n": "a"}])
        self.assertEqual(main.exec("DELETE FROM t"), 2)
        self.assertEqual(main.batch([db.exec_stmt("a"), db.query_stmt("b")]), [2, db.Rows(["n"], [])])
        self.assertEqual(main.read([db.query_stmt("c")]), [db.Rows(["n"], [])])
        json = [("content-type", "application/json")]
        read, write = "/wasmkeep-db/v1/read", "/wasmkeep-db/v1/write"
        self.assertEqual([c[:4] for c in calls], [("db/main", "POST", p, json) for p in (read, write, write, read)])
        self.assertEqual(calls[0][4], b'{"statements":[{"sql":"SELECT ?1","params":[{"integer":"1"}],"rows":true}]}')


if __name__ == "__main__":
    unittest.main()
