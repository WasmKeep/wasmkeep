import sqlite3
import unittest
from pathlib import Path
from unittest.mock import patch

import host_stub  # noqa: F401
from wasmkeep import steps

VECTORS = Path(__file__).resolve().parents[3] / "crates/wasmkeep-sdk/src/workflow/steps/wire-vectors.txt"


class Steps(unittest.TestCase):
    def test_vectors(self):
        to = steps.Next("loop", b"\0\xff")
        replies = {
            "next": steps.next(b"", to),
            "sleep-500": steps.sleep(b"", to, 500),
            "wait-500": steps.wait(b"", to, "ok", 500),
            "done-empty": steps.done(b""),
            "done-ff": steps.done(b"\xff"),
            "retry-busy": steps.retry("busy"),
            "retry-busy-loop": steps.retry("busy", to),
            "fail-stop": steps.fail("stop"),
        }
        for line in VECTORS.read_text().splitlines():
            if line.startswith(("#", "deadline|")):
                continue
            kind, case, text = line.split("|")
            if kind == "header":
                self.assertEqual((case, text), (steps._HEADER, steps._LIMITS))
                continue
            body = bytes.fromhex(text)
            valid = not case.startswith("bad-")
            with self.subTest(case=case):
                if kind == "request":
                    step = steps._decode(body)
                    self.assertEqual(step is not None, valid)
                    if valid:
                        payload = b"\xff" if case == "event-ff" else b""
                        position, key = 2, "0123456789abcdef0123456789abcdef-2"
                        signal = case.split("-")[0]
                        if case == "later":
                            position, key, signal = 2**64 - 1, "shop-42-18446744073709551615", "none"
                        self.assertEqual(step, steps.Step("v1", position, "loop", key, to.input, signal, payload))
                        for i in range(len(body)):
                            self.assertIsNone(steps._decode(body[:i]))
                else:
                    self.assertEqual(steps._valid(body), valid)
                    self.assertEqual(steps._valid(body, saved=True), valid and not case.startswith("retry"))
                    if valid:
                        self.assertEqual(steps._encode(replies[case]), body)
                        for i in range(len(body)):
                            self.assertFalse(steps._valid(body[:i]))

    def test_one_commit(self):
        db = sqlite3.connect(":memory:", isolation_level=None)
        self.addCleanup(db.close)
        db.row_factory = sqlite3.Row
        with patch.object(steps, "storage") as sql:
            sql.exec.side_effect = lambda stmt, *params: db.execute(stmt, params)
            sql.exec_durable.side_effect = sql.exec.side_effect
            sql.query.side_effect = lambda stmt, *params: db.execute(stmt, params).fetchall()
            steps.init_handler()
            db.execute("CREATE TABLE effects (id INTEGER PRIMARY KEY)")
            frame = bytes.fromhex(VECTORS.read_text().split("request|none|")[1].splitlines()[0])

            def write(step):
                db.execute("INSERT INTO effects VALUES (1)")
                raise ValueError("provider busy")

            self.assertEqual(steps._run(frame, write).body, steps._encode(steps.retry("provider busy")))
            self.assertEqual(steps._run(frame, lambda s: steps.done(bytes(65537))).status, 422)

            def save(step):
                db.execute("INSERT INTO effects VALUES (1)")
                return steps.done(b"ok")

            reply = steps._run(frame, save)
            self.assertEqual(reply.status, 200)
            self.assertEqual(steps._run(frame, write).body, reply.body)
            other = steps._run(frame.replace(b"loop", b"ship"), write)
            self.assertEqual((other.status, other.body), (409, "same key with different work"))
            sql.exec_durable.assert_called_once_with("COMMIT")
