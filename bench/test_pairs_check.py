#!/usr/bin/env python3
"""Tests of bench/kill/pairs_check.py: a round that keeps the contract passes,
and each way to break it is reported under its own line of the gates."""

import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent / "kill"))
import pairs_check  # noqa: E402

BOTH, ONE = "ledgerh/r0-0", "ledgerh/r0-1"


def record(holder, witness):
    return f"wasmkeep-owner 3\n{holder} 6f2a\n4\nhead -\nset-at 4\nexact\nidle-since -\nwitness {witness} {'0' * 32}\ntail -\n"


def round_(ending="late"):
    """Killed at 100 s. Each actor got writes 1 to 4 at 97 to 99.9 s; the
    bucket held 3 of BOTH's; one more write after the ending."""
    ops, seq = [], {1: 97.0, 2: 98.0, 3: 99.0, 4: 99.9}
    for actor, k in ((BOTH, 0), (ONE, 1)):
        ops += [{"actor": actor, "id": f"w0-{k}-{n}", "sent": at, "acked": at, "seq": n} for n, at in seq.items()]
    whole = {BOTH: [[n, f"w0-0-{n}"] for n in seq], ONE: [[n, f"w0-1-{n}"] for n in seq]}
    short = {BOTH: whole[BOTH][:3], ONE: whole[ONE]}
    kept = whole if ending == "back" else short
    end = {}
    for actor, k in ((BOTH, 0), (ONE, 1)):
        n = len(kept[actor]) + 1
        ops.append({"actor": actor, "id": f"w0-more-{k}-0", "sent": 200, "acked": 200, "seq": n})
        end[actor] = [*kept[actor], [n, f"w0-more-{k}-0"]]
    readings = {"bucket after the kills": {"at": 130, "rows": short, "errors": []},
                "back, node a": {"at": 190, "rows": kept, "errors": []},
                "bucket at the end": {"at": 210, "rows": end, "errors": []}}
    if ending != "back":
        readings = {"bucket after the kills": readings.pop("bucket after the kills"),
                    "after the loss was accepted": {"at": 180, "rows": kept, "errors": []}, **readings}
    # Written and read back, as a round is: no two readings share a row.
    return json.loads(json.dumps({
        "round": 0, "ending": ending, "pair": "ab", "actors": [BOTH, ONE], "ops": ops, "operator": [],
        "kills": [{"node": "a", "before": 99.99, "after": 100.0}, {"node": "b", "before": 100.0, "after": 100.01}],
        "records": {BOTH: record("held-a", "held-b"), ONE: record("held-a", "held-c")},
        "wait": [[BOTH, 131, 132, "read", 503, "held-c"], [ONE, 131, 132, "read", 200, "held-c"]],
        "readings": readings}))


def lines(out):
    return sorted({line for line, _ in pairs_check.judge(out)[0]})


class PairsCheck(unittest.TestCase):
    def test_the_contract_kept_passes(self):
        for ending in ("back", "gone", "late"):
            problems, void, numbers = pairs_check.judge(round_(ending))
            self.assertEqual((problems, void), ([], None), ending)
            self.assertEqual(numbers["both"], 1)
        self.assertEqual(numbers["lost"], 1)
        self.assertEqual(numbers["oldest_lost_ms"], 100)
        self.assertEqual(numbers["numbers_given_twice"], 1)

    def test_an_answer_during_the_wait(self):
        out = round_()
        out["wait"][0][4] = 200
        self.assertEqual(lines(out), [1])

    def test_a_write_lost_though_the_disks_came_back(self):
        out = round_("back")
        out["readings"]["back, node a"]["rows"][BOTH].pop()
        self.assertEqual(lines(out), [2])

    def test_more_or_less_than_the_bucket_held(self):
        out = round_()
        out["readings"]["after the loss was accepted"]["rows"][BOTH].pop()
        self.assertIn(3, lines(out))

    def test_more_than_two_seconds_of_writes_lost(self):
        out = round_()
        for label, reading in out["readings"].items():
            reading["rows"][BOTH] = [[1, "w0-0-1"]] + ([[2, "w0-more-0-0"]] if "end" in label else [])
        for op in out["ops"]:
            if op["id"] == "w0-more-0-0":
                op["seq"] = 2
        self.assertEqual(lines(out), [], "2 to 4 span 1.9 s")
        for op in out["ops"]:
            if op["id"] == "w0-0-2":
                op["sent"] = op["acked"] = 97.8
        self.assertEqual(lines(out), [4])

    def test_an_older_write_lost_and_a_newer_one_there(self):
        out = round_()
        for reading in out["readings"].values():
            reading["rows"][BOTH] = [r for r in reading["rows"][BOTH] if r[1] != "w0-0-2"]
        self.assertIn(4, lines(out))

    def test_a_lost_write_that_comes_back(self):
        out = round_()
        out["readings"]["bucket at the end"]["rows"][BOTH].append([5, "w0-0-4"])
        self.assertIn(5, lines(out))

    def test_an_actor_that_lost_one_node_loses_nothing(self):
        out = round_()
        out["readings"]["back, node a"]["rows"][ONE].pop()
        self.assertEqual(lines(out), [6])

    def test_doubles_holes_and_strangers(self):
        for row in ([4, "w0-1-4"], [6, "w0-1-9"]):
            out = round_()
            out["readings"]["back, node a"]["rows"][ONE].append(row)
            self.assertIn(7, lines(out))

    def test_an_actor_that_stays_away(self):
        out = round_()
        for op in out["ops"]:
            if "more-1" in op["id"]:
                op["acked"] = None
        self.assertIn(8, lines(out))

    def test_void_when_nothing_could_be_lost(self):
        out = round_()
        out["records"][BOTH] = record("held-a", "held-c")
        self.assertIsNotNone(pairs_check.judge(out)[1])


class TheEnd(unittest.TestCase):
    def test_an_actor_unread_and_a_verify_that_found_something(self):
        with tempfile.TemporaryDirectory() as folder:
            run = pathlib.Path(folder)
            for name in ("bucket1", "bucket2", "nodes/a", "nodes/b", "nodes/c"):
                (run / "read" / name / "ledgerh").mkdir(parents=True)
                (run / "read" / name / "ledgerh/r0-0.txt").write_text("1 w0-0-1\n")
            (run / "verify.log").write_text("fine\nverify-exit=0\n")
            self.assertEqual(pairs_check.judge_end(run), [])
            (run / "read/nodes/b/ledgerh/r0-0.txt").rename(run / "read/nodes/b/ledgerh/r0-0.error")
            (run / "verify.log").write_text("problem\nverify-exit=1\n")
            self.assertEqual(pairs_check.judge_end(run), [
                "could not be read: read/nodes/b/ledgerh/r0-0.error", "no reading: nodes/b", "cluster verify --deep"])


if __name__ == "__main__":
    unittest.main()
