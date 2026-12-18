#!/usr/bin/env python3
"""Tests for bench/shardwindow.py, on synthetic status logs."""

import contextlib
import io
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import shardwindow  # noqa: E402


def status(time, step, op=None, **rest):
    line = {"t": "status", "time": time, "step": step, "target": "http://n1"}
    if op is not None:
        line.update(op=op, source="users.0", shard="users.1")
    line.update(rest)
    return line


SPLIT_THEN_MERGE = [
    status(10.0, "idle", last_ended=0),
    status(12.0, "copying", 1, pages=1),
    status(12.4, "copying", 1, pages=2),
    status(20.0, "closed", 1),
    status(20.2, "sealed", 1),
    status(20.6, "committed", 1),
    status(21.0, "cleaning", 1),
    status(22.0, "unknown", 1),
    status(22.4, "idle", last_ended=1),
    status(30.0, "copying", 2),
    {"t": "poll-err", "time": 31.0, "target": "http://n1", "reason": "timeout"},
    status(32.0, "closed", 2, closed_ms=1500, reopenings=1),
    status(33.2, "copying", 2, closed_ms=1500, reopenings=1),
    status(34.0, "closed", 2, closed_ms=1500, reopenings=1),
    status(34.4, "cleaning", 2, closed_ms=1500, reopenings=1),
]


class Changes(unittest.TestCase):
    def test_steps_and_closed_window(self):
        found = shardwindow.changes(SPLIT_THEN_MERGE, 200)
        self.assertEqual(len(found), 2)
        first = found[0]
        self.assertEqual(first["op"], 1)
        self.assertEqual([s["step"] for s in first["steps"]],
                         ["copying", "closed", "sealed", "committed", "cleaning", "unknown"])
        self.assertEqual(first["steps"][0]["seconds"], 8.0)
        self.assertEqual(first["steps"][-1]["seconds"], 0.4)
        # closed at 20.0, the first step after the window at 21.0.
        self.assertEqual(first["closed_window_s"], 1.0)
        self.assertEqual(first["ended_at"], 22.4)
        self.assertEqual(first["pages"], 2)
        self.assertEqual(first["poll_errors"], 0)
        self.assertEqual(first["resolution_ms"], 200)

    def test_a_reopened_window_and_a_change_still_running(self):
        second = shardwindow.changes(SPLIT_THEN_MERGE, 200)[1]
        self.assertEqual(second["op"], 2)
        # From the first closed poll (32.0) to the first poll out of it (33.2).
        self.assertEqual(second["closed_window_s"], 1.2)
        self.assertEqual(second["closed_ms"], 1500)
        self.assertEqual(second["reopenings"], 1)
        self.assertEqual(second["poll_errors"], 1)
        self.assertIsNone(second["ended_at"])
        self.assertIsNone(second["steps"][-1]["seconds"])

    def test_a_new_op_ends_the_last_one(self):
        lines = [status(1.0, "copying", 1), status(2.0, "closed", 1),
                 status(3.0, "copying", 2)]
        found = shardwindow.changes(lines, 100)
        self.assertEqual([c["op"] for c in found], [1, 2])
        # The window ends when the next change is seen.
        self.assertEqual(found[0]["closed_window_s"], 1.0)

    def test_a_change_between_two_polls_is_counted(self):
        lines = [status(1.0, "idle", last_ended=3),
                 {"t": "poll-err", "time": 1.5, "target": "http://n1", "reason": "timeout"},
                 status(2.0, "idle", last_ended=4),
                 status(3.0, "copying", 5), status(4.0, "idle", last_ended=5)]
        report = shardwindow.analyze(lines, 50)
        self.assertEqual(len(report["changes"]), 1)
        self.assertEqual(report["not_seen"],
                         [{"after": 1.0, "before": 2.0, "count": 1, "last_ended": 4}])
        self.assertEqual(report["poll_errors"], 1)

    def test_require_window(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "status.ndjson")
            with open(path, "w", encoding="utf-8") as handle:
                for line in (status(1.0, "idle", last_ended=3),
                             status(2.0, "idle", last_ended=4)):
                    handle.write(json.dumps(line) + "\n")
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(shardwindow.main(["--status", path]), 0)
                self.assertEqual(shardwindow.main(["--status", path, "--require-window"]), 1)

    def test_no_window_seen(self):
        lines = [status(1.0, "copying", 1), status(2.0, "cleaning", 1),
                 status(3.0, "idle")]
        self.assertIsNone(shardwindow.changes(lines, 100)[0]["closed_window_s"])


class Main(unittest.TestCase):
    def test_end_to_end(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "status.ndjson")
            with open(path, "w", encoding="utf-8") as handle:
                for line in SPLIT_THEN_MERGE:
                    handle.write(json.dumps(line) + "\n")
            report = os.path.join(tmp, "report.json")
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                code = shardwindow.main(["--status", path, "--json", report])
            self.assertEqual(code, 0)
            summary = json.loads(out.getvalue().strip().splitlines()[-1])
            self.assertEqual(summary["changes"], 2)
            self.assertEqual(summary["ended"], 1)
            self.assertEqual(summary["closed_window_max_s"], 1.2)
            with open(report, encoding="utf-8") as handle:
                self.assertEqual(len(json.load(handle)["changes"]), 2)

    def test_a_bad_line(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "status.ndjson")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write("{not json\n")
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                self.assertEqual(shardwindow.main(["--status", path]), 2)


if __name__ == "__main__":
    unittest.main()
