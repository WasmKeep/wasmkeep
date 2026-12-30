#!/usr/bin/env python3
"""Break the evidence of the two live-owner cells, without changing it on disk.

python3 -IB bench/test_live_check.py [PAUSED/trial.json CLOCK/trial.json]

Without them it takes the two runs kept in bench/kill/recorded.
"""

import copy
import json
import lzma
import pathlib
import sys
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "kill"))
import live_check


class Controls(unittest.TestCase):
    def fails(self, data, why):
        errors = live_check.judge(data)
        self.assertTrue(any(why in error for error in errors), errors[:5])

    def test_paused(self):
        data = copy.deepcopy(self.paused)
        self.assertEqual(live_check.judge(data), self.pause_errors)
        r = data["rounds"][-1]
        # An old request, its answer delayed past the succession. The rows
        # and numbers still agree throughout, only the owner gate can see it.
        old = next(o for o in r["ops"] if o["owner"] == "a" and o["phase"] == "load" and o["status"] == 200)
        old["done"] = r["resume"] + 0.01
        self.fails(data, "old owner acknowledged")

    def test_clock(self):
        data = copy.deepcopy(self.clock)
        self.assertEqual(live_check.judge(data), [])
        alarm = data["rounds"][0]["alarm"]
        data["reads"]["bucket2"][alarm["actor"]] = 0
        self.fails(data, "missing fired alarm")

    def test_bypassed_clock(self):
        data = copy.deepcopy(self.clock)
        proof = data["proof"]
        proof["samples"] = [proof["samples"][-1]]
        self.fails(data, "serving binary did not follow")

    def test_missing_warning(self):
        data = copy.deepcopy(self.clock)
        for sample in data["rounds"][0]["samples"]:
            sample["warnings"] = []
        self.fails(data, "missing clock warning")

    def test_bucket_must_answer_the_held_upload_during_the_pause(self):
        r = copy.deepcopy(self.paused["rounds"][-1])
        r["paused_wall"] = r["resume_wall"] - 32
        good = {"id": r["upload"]["total"], "status": 200, "at": r["resume_wall"] - 1}
        for answers in ([], [{**good, "status": 503}], [{**good, "id": 0}],
                        [{**good, "at": r["paused_wall"]}], [{**good, "at": r["resume_wall"]}]):
            r["answered"] = answers
            self.assertIn("no held upload landed during pause", live_check.pause_errors(r))
        r["answered"] = [good]
        self.assertEqual(live_check.pause_errors(r), [])

    def test_no_upload(self):
        data = copy.deepcopy(self.paused)
        data["rounds"][-1]["stopped_upload"]["held"] = 0
        self.fails(data, "no segment held")

    def test_no_takeover(self):
        data = copy.deepcopy(self.paused)
        r = data["rounds"][-1]
        for snapshot in r["records"]:
            snapshot["ledger/r3"] = r["initial"]["ledger/r3"]
        self.fails(data, "no proven takeover")

    def test_no_fence_explanation(self):
        data = copy.deepcopy(self.paused)
        r = data["rounds"][-1]
        r["after"].update(exit=1, diagnostics=[])
        self.fails(data, "unexplained exit")

    def test_incomplete_drift(self):
        data = copy.deepcopy(self.clock)
        drift = next(r for r in data["rounds"] if r["fault"] == "drift")
        drift["changes"].pop(1)
        self.fails(data, "missing or too fast")

    def test_peer_tail_only_in_first_read(self):
        data = copy.deepcopy(self.paused)
        data["reads"]["bucket1"]["ledgerh/r0"].pop()
        self.assertEqual(live_check.judge(data), self.pause_errors)
        data["reads"]["bucket2"]["ledgerh/r0"].pop()
        self.fails(data, "is missing")

    def test_missing_write(self):
        data = copy.deepcopy(self.paused)
        data["reads"]["bucket2"]["ledger/r0"].pop()
        self.fails(data, "is missing")

    def test_reused_number(self):
        data = copy.deepcopy(self.clock)
        saved = [o for o in data["rounds"][0]["ops"] if o["actor"] == "ledger/r0" and o["status"] == 200]
        saved[1]["seq"] = saved[0]["seq"]
        self.fails(data, "number handed out twice")

    def test_applied_twice(self):
        data = copy.deepcopy(self.paused)
        rows = data["reads"]["a"]["ledger/r0"]
        rows.append(rows[0])
        self.fails(data, "present 2 times")


def recorded(path):
    path = pathlib.Path(path)
    with (lzma.open if path.suffix == ".xz" else open)(path, "rt", encoding="utf-8") as file:
        return json.load(file)


if __name__ == "__main__":
    if len(sys.argv) not in (1, 3):
        sys.exit(__doc__)
    kept = [HERE / "kill/recorded" / f"{cell}.json.xz" for cell in ("paused", "clock")]
    Controls.paused, Controls.clock = map(recorded, sys.argv[1:] or kept)
    # The retained trial predates relay answers. New trials must pass every gate.
    Controls.pause_errors = [] if sys.argv[1:] else ["32: no held upload landed during pause"]
    unittest.main(argv=sys.argv[:1])
