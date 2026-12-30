#!/usr/bin/env python3
"""Tests of bench/kill/pairs_check.py: a round that keeps the contract passes,
and each way to break it is reported under its own line of the gates."""

import argparse
import http.server
import json
import pathlib
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent / "kill"))
import check  # noqa: E402
import pairs_check  # noqa: E402
import rule  # noqa: E402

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


def told():
    """Four actors. a died with `first` on its way, b with `second`; c told five writes and
    `first`, then `second` landed, and a and b go on with what c had said."""
    actors, ops, said, end = [f"ledger/r0-{k}" for k in range(4)], [], {}, {}
    for k, actor in enumerate(actors):
        ops += [{"actor": actor, "id": f"w0-{k}-{n}", "sent": 90 + n, "acked": 90.1 + n, "seq": n + 1} for n in range(5)]
        ops += [{"actor": actor, "id": f"w0-{k}-{word}", "sent": at, "acked": None, "seq": None} for word, at in (("first", 100), ("second", 117))]
        ops.append({"actor": actor, "id": f"w0-more-{k}-0", "sent": 160, "acked": 160.1, "seq": 7})
        said[actor] = [[n + 1, f"w0-{k}-{n}"] for n in range(5)] + [[6, f"w0-{k}-first"]]
        end[actor] = [*said[actor], [7, f"w0-more-{k}-0"]]
    return json.loads(json.dumps({
        "round": 0, "ending": "told", "how": "kill", "pair": "ab", "third": "c", "actors": actors, "ops": ops, "kills": [], "started": 170,
        "between": {a: [115, 116, "b", rows[:5]] for a, rows in said.items()}, "told": {a: [130, 131, "c", rows] for a, rows in said.items()},
        "late": {"b": [{"at": 135, "status": 200, "path": f"/b/x/state/kill/main/actors/{a}/wal/2-6-6.ltx"} for a in actors]},
        "rule": {"before": {}, "after": {"ownership_anchors_total/written": 4}, "then": [{"restore_late_objects_total": 1}, {"restore_late_objects_total": 3}]},
        "readings": {**{label: {"at": 150, "rows": said, "errors": []} for label in
                         ("bucket after the late upload", "after the late upload, node a", "after the late upload, node b")},
                     **{f"back, node {n}": {"at": 190, "rows": end, "errors": []} for n in "abc"},
                     "bucket at the end": {"at": 200, "rows": end, "errors": []}},
        "operator": [{"words": ["cluster", "verify", "--app", app], "exit": 0} for app in ("kill/main", "kill/held")]}))


class Told(unittest.TestCase):
    def test_what_should_happen_passes(self):
        problems, void, numbers = pairs_check.judge(told())
        self.assertEqual((problems, void), ([], None))
        self.assertEqual(numbers, {"about": 4, "anchors": 4, "late_left_out": 4})

    def test_the_first_two_answers_must_include_earlier_writes(self):
        for word in ("between", "told"):
            for size in (0, 4):
                with self.subTest(word=word, size=size):
                    out = told()
                    del out[word]["ledger/r0-0"][3][size:]
                    self.assertIn(2, lines(out))

    def test_every_later_reading_of_each_actor(self):
        for label in told()["readings"]:
            with self.subTest(label=label):
                out = told()
                del out["readings"][label]["rows"]["ledger/r0-0"]
                self.assertIn(4, lines(out))
                del out["readings"][label]
                self.assertIn(4, lines(out))

    def test_a_retry_does_not_erase_an_acknowledgement(self):
        out = told()
        out["ops"].append({**out["ops"][0], "acked": None, "seq": None})
        out["between"]["ledger/r0-0"][3].pop(0)
        self.assertIn(2, lines(out))

    def test_verify_both_apps(self):
        out = told()
        out["operator"].pop()
        self.assertIn(6, lines(out))
        out["operator"] *= 2
        self.assertIn(6, lines(out))

    def test_an_answer_taken_back(self):
        out = told()
        out["readings"]["after the late upload, node a"]["rows"]["ledger/r0-1"][5] = [6, "w0-1-second"]
        self.assertEqual(lines(out), [1])
        out = told()
        out["readings"]["after the late upload, node a"]["rows"]["ledger/r0-1"].append([7, "w0-1-second"])
        self.assertEqual(lines(out), [1], "after it, though it was written before the read")

    def test_an_acknowledged_write_that_is_missing(self):
        out = told()
        out["readings"]["bucket at the end"]["rows"]["ledger/r0-2"].pop()
        self.assertEqual(lines(out), [2])

    def test_a_number_twice(self):
        out = told()
        out["readings"]["bucket at the end"]["rows"]["ledger/r0-2"][6][0] = 6
        self.assertEqual(lines(out), [3])

    def test_an_actor_that_a_node_does_not_open(self):
        out = told()
        out["readings"]["after the late upload, node a"]["errors"].append("ledger/r0-0: 503")
        self.assertEqual(lines(out), [4])
        out = told()
        out["between"]["ledger/r0-0"] = None
        self.assertEqual(lines(out), [4])

    def test_no_write_taken_and_a_verify_that_found_something(self):
        out = told()
        out["ops"][-1]["acked"] = 171
        out["operator"][0]["exit"] = 3
        self.assertEqual(lines(out), [5, 6])

    def test_by_luck(self):
        for where in ("after", "then"):
            out = told()
            out["rule"][where] = {} if where == "after" else [{}, {}]
            self.assertEqual(lines(out), [7], where)

    def test_void(self):
        for path in ("told", "late"):
            out = told()
            if path == "told":
                out["told"]["ledger/r0-0"][1] = 136  # answered once it had landed
            else:
                out["late"]["b"][0]["status"] = 412
            problems, void, _ = pairs_check.judge(out)
            self.assertEqual(problems, [], path)
            self.assertIn("only 3 actors", void)


class Rule(unittest.TestCase):
    def rows(self):
        anchors, stuck = 'ownership_anchors_total app="main",outcome="written"', 'unproven_actors app="main",state="stuck"'
        on = {"floor": "0.28", "live": 3, "say": 3, "heads": True}
        return [{"at": 0, "nodes": {"a": {anchors: 5, stuck: 1}, "b": None}, "apps": {"kill/main": {**on, "floor": "0.27", "say": 0}}},
                {"at": 60, "nodes": {"a": {anchors: 2, stuck: 0}, "b": {}}, "apps": {"kill/main": on}},
                {"at": 120, "nodes": {"a": {anchors: 3, stuck: 0}, "b": {stuck: 0}, "c": {stuck: 0}},
                 "apps": {"kill/main": on.copy(), "kill/held": on.copy()}}]

    def judge(self, rows, **how):
        with tempfile.TemporaryDirectory() as run:
            (pathlib.Path(run) / "rule.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
            return [good for _, good, _ in rule.judge(run, **how)]

    def test_only_the_last_look_counts(self):
        for last in ({"live": 2, "say": 2}, {"say": 0}):
            rows = self.rows()
            rows[-1]["apps"]["kill/main"].update(last)
            self.assertIn(False, self.judge(rows))
        for apps in ("status failed", {}, {"kill/main": self.rows()[-1]["apps"]["kill/main"]}):
            rows = self.rows()
            rows[-1]["apps"] = apps
            self.assertIn(False, self.judge(rows))

    def test_every_node_must_answer_with_metrics(self):
        rows = self.rows()
        rows[-1]["nodes"]["b"] = None
        self.assertIn(False, self.judge(rows))

    def test_a_cell_in_which_no_node_looked_says_so(self):
        rows = self.rows()
        for row in rows:
            row["nodes"] = {n: {} for n in "abc"}
        with tempfile.TemporaryDirectory() as run:
            (pathlib.Path(run) / "rule.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
            said = {what: (good, detail) for what, good, detail in rule.judge(run)}
        self.assertEqual(said["no sleeping actor whose restore failed"][0], True)
        self.assertIn("not tried", said["no sleeping actor whose restore failed"][1])

    def test_a_page_without_our_metrics_is_no_page(self):
        class Answer(http.server.BaseHTTPRequestHandler):
            text = ""

            def do_GET(self):
                self.send_response(200)
                self.end_headers()
                self.wfile.write(self.text.encode())

            def log_message(self, *_):
                pass

        with http.server.HTTPServer(("127.0.0.1", 0), Answer) as server:
            threading.Thread(target=server.serve_forever, daemon=True).start()
            target = f"127.0.0.1:{server.server_port}"
            for text, want in (("", None), ("starting", None), ('wasmkeep_info{version="1"} 1\n', {})):
                Answer.text = text
                self.assertEqual(rule.page(target), want)
            server.shutdown()

    def test_a_missing_measurement_is_not_a_zero(self):
        for metrics in ({'info version="0.28.0"': 1}, {'bad': 0}):
            rows = self.rows()
            rows[-1]["nodes"]["b"] = metrics
            self.assertIn(False, self.judge(rows))

    def test_missing_words_or_unreadable_count(self):
        rows = self.rows()
        del rows[-1]["apps"]["kill/main"]["say"]
        self.assertIn(False, self.judge(rows))
        rows = self.rows()
        rows[-1]["nodes"]["b"] = {'unproven_actors state="stuck"': None}
        self.assertIn(False, self.judge(rows))

    def test_one_final_look_before_shutdown(self):
        with tempfile.TemporaryDirectory() as folder:
            path = pathlib.Path(folder) / "rule.jsonl"
            args = argparse.Namespace(out=path, target=list("abc"))
            stop = threading.Event()

            def status(_):
                stop.set()
                return self.rows()[-1]["apps"]

            with patch.object(rule, "state", status), patch.object(rule, "page", return_value={'unproven_actors state="stuck"': 0}):
                rule.watch(args, stop)
            rows = path.read_text().splitlines()
            self.assertEqual(len(rows), 2)
            self.assertIn("apps", json.loads(rows[-1]))
            self.assertTrue(all(good for _, good, _ in rule.judge(folder)))

    def test_missing_rule_file(self):
        with tempfile.TemporaryDirectory() as run:
            script = pathlib.Path(pairs_check.__file__)
            result = subprocess.run([sys.executable, "-I", script, run], capture_output=True, text=True)
            self.assertEqual(result.returncode, 1, result.stdout)
            self.assertIn("rule.jsonl", result.stdout)

    def test_on_from_the_finalize(self):
        self.assertEqual(rule.counted(self.rows())["ownership_anchors_total/written"], 8, "a node that began again counts from 0")
        self.assertEqual(self.judge(self.rows(), anchors=True), [True, True, True, True])

    def test_each_way_to_be_off(self):
        for what in ({"floor": "0.27"}, {"floor": None}, {"heads": False}, {"say": 2}):
            rows = self.rows()
            rows[-1]["apps"]["kill/main"] |= what
            self.assertIn(False, self.judge(rows), what)
        rows = self.rows()
        rows[2]["nodes"]["a"]['unproven_actors app="main",state="stuck"'] = 1
        for row in rows:
            row["nodes"]["a"].pop('ownership_anchors_total app="main",outcome="written"')
        self.assertEqual(self.judge(rows, anchors=True), [True, True, False, False])
        self.assertEqual(self.judge([]), [False])


class OnlyRead(unittest.TestCase):
    def verdict(self, answer="1:q{n}-0,2:q{n}-1,3:q{n}-2,4:q{n}-3,5:q{n}-4", rows=5, readers=6):
        with tempfile.TemporaryDirectory() as folder:
            run, out = pathlib.Path(folder), []
            (run / "logs").mkdir()
            (run / "read/ledger").mkdir(parents=True)
            for n in range(6):
                out += [f"ack 1 q{n} q{n}-{i} {i + 1}" for i in range(5)]
                if n < readers:
                    out.append(f"told 2 q{n} 1:q{n}-0,2:q{n}-1,3:q{n}-2,4:q{n}-3,5:q{n}-4")
                (run / f"read/ledger/q{n}.txt").write_text("".join(f"{i + 1} q{n}-{i}\n" for i in range(rows)))
            out.append("told 3 q0 " + answer.replace("{n}", "0"))
            (run / "logs/reads-ledger.log").write_text("\n".join(out) + "\n")
            verdict = check.Verdict()
            check.judge_reads(verdict, run, "ledger", {"node a": run / "read"})
            return bool(verdict.failed), bool(verdict.void)

    def test_one_actor_read_is_not_enough(self):
        self.assertEqual(self.verdict(readers=0), (False, True))

    def test_each_answer_is_the_same(self):
        self.assertEqual(self.verdict(), (False, False))
        self.assertEqual(self.verdict(answer="1:q{n}-0"), (True, False))
        self.assertEqual(self.verdict(rows=4), (True, False))


class Upgrade(unittest.TestCase):
    def test_timeout_even_with_exit_zero(self):
        script = pathlib.Path(check.__file__).with_name("upgrade.sh")
        with tempfile.TemporaryDirectory() as folder:
            for name, reply in (("curl", 'wasmkeep_info{version="1.2.3"} 1'), ("cli", "not every node has followed yet (b)")):
                path = pathlib.Path(folder) / name
                path.write_text(f"#!/bin/sh\necho '{reply}'\n")
                path.chmod(0o700)
            result = subprocess.run(["bash", script, "1.2.3", "0"], capture_output=True, text=True,
                                    env=dict(PATH=f"{folder}:/usr/bin", KILL_A="a", KILL_B="b", KILL_C="c",
                                             KILL_METRICS="1", KILL_BIN="cli", KILL_BUCKET="bucket"))
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertNotIn("upgraded", result.stdout)

    def test_no_switch_evidence(self):
        self.assertFalse(check.upgraded(["upgraded"]))
        self.assertFalse(check.upgraded(["not every node has followed yet (b)", "upgraded"]))

    def test_only_a_later_success_for_the_same_app_settles_a_timeout(self):
        log = ["time kill/main: kill/main: not every node has followed yet (b)",
               "time kill/held: kill/held: the recorded-head format is already enabled", "upgraded"]
        self.assertFalse(check.upgraded(log))
        log.insert(1, "time kill/main: kill/main: every node goes by the ownership records from now on.")
        self.assertTrue(check.upgraded(log))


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
