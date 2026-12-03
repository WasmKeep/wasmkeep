#!/usr/bin/env python3
"""Tests for bench/ledger_check.py, on synthetic logs and exports."""

import contextlib
import io
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ledger_check  # noqa: E402


def run(log_lines, exports):
    """exports: {actor: [lines]}. Returns (exit status, output)."""
    with tempfile.TemporaryDirectory() as tmp:
        log = os.path.join(tmp, "g0.log")
        with open(log, "w", encoding="utf-8") as handle:
            handle.write("\n".join(log_lines) + "\n")
        directory = os.path.join(tmp, "exports")
        os.mkdir(directory)
        for actor, lines in exports.items():
            with open(os.path.join(directory, actor + ".txt"), "w", encoding="utf-8") as handle:
                handle.write("".join(line + "\n" for line in lines))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            status = ledger_check.main(["--log", log, "--exports", directory])
        return status, out.getvalue()


GOOD_LOG = [
    "sent 1.0 a0 g0-a0-1", "ack 1.1 a0 g0-a0-1 1",
    "sent 2.0 a0 g0-a0-2", "err 2.1 a0 g0-a0-2 http-503", "ack 2.5 a0 g0-a0-2 2",
]
GOOD = {"a0": ["1 g0-a0-1", "2 g0-a0-2"]}


class LedgerCheck(unittest.TestCase):
    def test_clean_run_passes(self):
        status, out = run(GOOD_LOG, GOOD)
        self.assertEqual(status, 0, out)
        self.assertIn("acknowledged and found:            2", out)
        self.assertIn("http-503 x1", out)
        self.assertTrue(out.rstrip().endswith("PASS"))

    def test_acknowledged_id_missing_fails(self):
        status, out = run(GOOD_LOG, {"a0": ["1 g0-a0-1"]})
        self.assertEqual(status, 1)
        self.assertIn("acknowledged and missing (0):      1", out)

    def test_id_never_sent_fails(self):
        status, out = run(GOOD_LOG, {"a0": GOOD["a0"] + ["3 g0-a0-99"]})
        self.assertEqual(status, 1)
        self.assertIn("present but never sent (0):          1", out)

    def test_id_sent_to_another_actor_fails(self):
        status, out = run(GOOD_LOG + ["sent 3.0 a1 g0-a1-1"],
                          {"a0": GOOD["a0"] + ["3 g0-a1-1"], "a1": []})
        self.assertEqual(status, 1)
        self.assertIn("present but never sent (0):          1", out)

    def test_duplicate_id_fails(self):
        status, out = run(GOOD_LOG, {"a0": GOOD["a0"] + ["3 g0-a0-2"]})
        self.assertEqual(status, 1)
        self.assertIn("duplicates (0):                      1", out)

    def test_duplicate_seq_fails(self):
        status, out = run(GOOD_LOG, {"a0": ["1 g0-a0-1", "1 g0-a0-2"]})
        self.assertEqual(status, 1)
        self.assertIn("duplicates (0):                      1", out)

    def test_sequence_hole_fails(self):
        log = GOOD_LOG + ["sent 3.0 a0 g0-a0-3", "ack 3.1 a0 g0-a0-3 4"]
        status, out = run(log, {"a0": GOOD["a0"] + ["4 g0-a0-3"]})
        self.assertEqual(status, 1)
        self.assertIn("sequence holes (0):                  1", out)

    def test_sequence_must_start_at_one(self):
        status, out = run(["sent 1.0 a0 g0-a0-1", "ack 1.1 a0 g0-a0-1 2"], {"a0": ["2 g0-a0-1"]})
        self.assertEqual(status, 1)
        self.assertIn("sequence holes (0):                  1", out)

    def test_acknowledged_with_another_number_fails(self):
        status, out = run(GOOD_LOG, {"a0": ["1 g0-a0-2", "2 g0-a0-1"]})
        self.assertEqual(status, 1)
        self.assertIn("other seq (0):       2", out)

    def test_unacknowledged_present_or_absent_is_counted_not_failed(self):
        log = GOOD_LOG + ["sent 3.0 a0 g0-a0-3", "err 3.1 a0 g0-a0-3 timeout",
                          "sent 4.0 a0 g0-a0-4", "err 4.1 a0 g0-a0-4 gave-up"]
        status, out = run(log, {"a0": GOOD["a0"] + ["3 g0-a0-3"]})
        self.assertEqual(status, 0, out)
        self.assertIn("sent, not acknowledged:              2", out)
        self.assertIn("present:                           1", out)
        self.assertIn("absent:                            1", out)

    def test_unacknowledged_hole_still_fails(self):
        # Id 3 absent and id 4 present: number 3 is a hole nobody can explain
        # (a number is taken only with its id).
        log = GOOD_LOG + ["sent 3.0 a0 g0-a0-3", "sent 4.0 a0 g0-a0-4"]
        status, out = run(log, {"a0": GOOD["a0"] + ["4 g0-a0-4"]})
        self.assertEqual(status, 1)

    def test_retried_acknowledgement_with_same_number_passes(self):
        log = ["sent 1.0 a0 g0-a0-1", "ack 1.1 a0 g0-a0-1 1", "ack 1.2 a0 g0-a0-1 1"]
        status, out = run(log, {"a0": ["1 g0-a0-1"]})
        self.assertEqual(status, 0, out)

    def test_actor_without_export_fails(self):
        status, out = run(GOOD_LOG, {})
        self.assertEqual(status, 1)
        self.assertIn("no export", out)

    def test_acknowledged_without_sent_fails(self):
        status, out = run(["ack 1.1 a0 g0-a0-1 1"], {"a0": ["1 g0-a0-1"]})
        self.assertEqual(status, 1)

    def test_bad_export_line_is_an_input_error(self):
        status, _ = run(GOOD_LOG, {"a0": ["not a row at all"]})
        self.assertEqual(status, 2)

    def test_two_generators_logs_merge(self):
        with tempfile.TemporaryDirectory() as tmp:
            for gen in ("g0", "g1"):
                with open(os.path.join(tmp, gen + ".log"), "w", encoding="utf-8") as h:
                    h.write(f"sent 1.0 a0 {gen}-a0-1\nack 1.1 a0 {gen}-a0-1 {gen[1:] and int(gen[1]) + 1}\n")
            os.mkdir(os.path.join(tmp, "e"))
            with open(os.path.join(tmp, "e", "a0.txt"), "w", encoding="utf-8") as h:
                h.write("1 g0-a0-1\n2 g1-a0-1\n")
            with contextlib.redirect_stdout(io.StringIO()):
                status = ledger_check.main(["--log", os.path.join(tmp, "g0.log"),
                                            "--log", os.path.join(tmp, "g1.log"),
                                            "--exports", os.path.join(tmp, "e")])
            self.assertEqual(status, 0)


if __name__ == "__main__":
    unittest.main()
