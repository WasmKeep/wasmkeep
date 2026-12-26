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


KEPT, CALM = "ledgerh/r1-0", "ledger/r1-1"


def hung():
    """The uploads of a hang from 100 to 136 s, b killed at 100.8 s. Each actor got
    writes 1 to 4 before; the bucket had 2 of KEPT's. Its fifth was answered with an
    error. It answers 5 s after the bucket does, and takes one more write."""
    ops, rows = [], {}
    for k, actor in enumerate((KEPT, CALM)):
        ops += [{"actor": actor, "id": f"w1-{k}-{n}", "sent": 96.0 + n, "acked": 96.1 + n, "seq": n} for n in range(1, 5)]
        rows[actor] = [[n, f"w1-{k}-{n}"] for n in range(1, 5)]
    ops.append({"actor": KEPT, "id": "w1-0-5", "sent": 101, "acked": None, "seq": None, "why": "http-500"})
    after = {a: [*held, [5, f"w1-more-{k}-0"]] for k, (a, held) in enumerate(rows.items())}
    ops += [{"actor": a, "id": f"w1-more-{k}-0", "sent": 150, "acked": 151, "seq": 5} for k, a in enumerate(rows)]
    tail = record("held-a", "held-b").replace("held-a 6f2a", "-").replace("witness held-b " + "0" * 32, "witness -").replace("tail -", f"tail held-b {'0' * 32} 4")
    lease = "wasmkeep_node_lease_failures_total"
    return json.loads(json.dumps({
        "round": 1, "ending": "hung", "pair": "ab", "owner": "a", "how": "late", "actors": [KEPT, CALM], "ops": ops,
        "kills": [{"node": "b", "before": 100.8, "after": 100.81}], "hung": 100, "let go": 136, "started": 160,
        "records": {KEPT: record("held-a", "held-b"), CALM: record("c", "-")}, "records then": {KEPT: tail, CALM: record("c", "-")},
        "counters": [{lease: 3}, {lease: 3}, {lease: 4}], "ready": [], "relay": {"how": "late", "held": 2, "total": 7},
        "answers": {KEPT: [141, "c", "held-a", 9, rows[KEPT]]}, "operator": [{"words": ["cluster", "verify"], "exit": 0, "stdout": ""}],
        "readings": {"bucket while it hung": {"at": 135, "rows": {KEPT: rows[KEPT][:2], CALM: rows[CALM]}, "errors": []},
                     "witness dead, node a": {"at": 145, "rows": rows, "errors": []},
                     "back, node b": {"at": 170, "rows": after, "errors": []},
                     "bucket at the end": {"at": 180, "rows": after, "errors": []}}}))


class Hung(unittest.TestCase):
    def test_what_should_happen_passes(self):
        problems, void, numbers = pairs_check.judge(hung())
        self.assertEqual((problems, void), ([], None))
        self.assertEqual(numbers, {"given_up": 1, "of_the_third": 1, "only_kept": 2, "refused_writes": 1, "slowest_answer_ms": 5000})

    def test_an_actor_that_waits_for_its_witness(self):
        for at in (None, 136 + 61):
            out = hung()
            out["answers"][KEPT][0] = at
            self.assertEqual(lines(out), [1], at)

    def test_an_acknowledged_write_that_is_missing(self):
        for label in ("witness dead, node a", "back, node b", "bucket at the end"):
            out = hung()
            del out["readings"][label]["rows"][KEPT][3:]
            self.assertIn(2, lines(out), label)
        out = hung()
        out["answers"][KEPT][4].pop()
        self.assertEqual(lines(out), [2], "in the first answer")

    def test_a_refused_write_that_is_there(self):
        for label, at in (("witness dead, node a", 4), ("bucket at the end", 5)):
            out = hung()
            held = out["readings"][label]["rows"][KEPT]
            held.insert(at, [at + 1, "w1-0-5"])
            self.assertEqual(lines(out), [3], label)

    def test_doubles_holes_strangers_and_other_numbers(self):
        for row in ([5, "w1-0-4"], [6, "w1-more-0-0"], [5, "w1-0-9"]):
            out = hung()
            out["readings"]["witness dead, node a"]["rows"][KEPT].append(row)
            self.assertIn(4, lines(out), row)
        out = hung()
        held = out["readings"]["witness dead, node a"]["rows"][KEPT]
        held[2][1], held[3][1] = held[3][1], held[2][1]
        self.assertEqual(lines(out), [4])

    def test_the_other_actors_lose_nothing(self):
        out = hung()
        out["readings"]["witness dead, node a"]["rows"][CALM].pop()
        self.assertEqual(lines(out), [5])

    def test_an_actor_that_cannot_be_read(self):
        out = hung()
        out["readings"]["bucket while it hung"]["errors"].append("actor has no retained history in this bucket")
        self.assertEqual(lines(out), [], "nothing of it had landed yet")
        out["readings"]["back, node b"]["errors"].append("503")
        self.assertEqual(lines(out), [6])

    def test_an_actor_that_takes_no_write(self):
        out = hung()
        out["ops"][-2]["acked"] = 161  # only once the witness was back
        self.assertEqual(lines(out), [6])

    def test_verify_at_the_end(self):
        out = hung()
        out["operator"][-1]["exit"] = 3
        self.assertEqual(lines(out), [7])

    def test_void(self):
        def lease(out):
            out["counters"][-1]["wasmkeep_node_lease_failures_total"] = 5

        def ready(out):
            out["ready"].append([110, "not ready 503"])

        def kept(out):
            out["records then"][KEPT] = record("held-a", "held-b")

        def landed(out):
            out["readings"]["bucket while it hung"]["rows"][KEPT] = out["readings"]["witness dead, node a"]["rows"][KEPT]

        def held(out):
            out["relay"]["total"] = 0

        def refused(out):
            out["ops"] = [o for o in out["ops"] if o["acked"]]
        for how in (lease, ready, kept, landed, held, refused):
            out = hung()
            how(out)
            problems, void, _ = pairs_check.judge(out)
            self.assertEqual(problems, [], how.__name__)
            self.assertIsNotNone(void, how.__name__)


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
