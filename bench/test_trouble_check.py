#!/usr/bin/env python3
"""Small records in the format of bench/kill/trouble.py. Break one promise at a time."""

import contextlib
import io
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent / "kill"))
import trouble
import trouble_check

HELD = 30 << 20  # bytes held in the records' troubles


class Controls(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.run = pathlib.Path(folder.name)
        app = dict(floor="0.32", gated=["big", "ledger"], versions=dict.fromkeys("abc", "0.32.0"))
        self.data = dict(plan=trouble.SHORT, seconds=30, initial=app, final=app, begun=5, warm=10, verify=0, rounds=[], reads={}, said={},
                         starts=[[n, "started 1", 2] for n in "abc"], stops=["stop 1, exit 0"] * 3,
                         actors=["ledger/g0", "ledger/g1", "ledger/g2", "big/l0", "strict/x0"])
        self.logs = {a: [] for a in self.data["actors"]}
        self.rows = {a: [] for a in self.data["actors"]}
        self.count = 0
        pids = {n: dict(pid=1, exit=None) for n in "abc"}
        for i, (kind, how, victim) in enumerate(trouble.SHORT):
            t = 20 + 50 * i
            # One answer before the trouble, one that it holds and then tells, one that becomes "unknown".
            for actor, node in zip(list(self.rows)[:5], "abcab"):
                self.write(actor, t - 3, t - 2.5, node)
                self.write(actor, t - 0.5, t + 30.5, node, *(["ConnectionResetError"] if node == victim else []))
                self.write(actor, t + 1, t + 22, node, "ConnectionResetError" if node == victim else "unknown", keep=i == 0)
                self.write(actor, t + 31, t + 32, "a" if node == victim else node)
            r = dict(index=i, kind=kind, how=how, victim=victim, before=pids, hold=t - 0.1, held=t, stopped=dict.fromkeys("abc", 9),
                     recovered=t + 35)
            r.update({"pass": t + 30, "passed": t + 30.1})
            if victim:
                r.update(kill=t + 15, dead=t + 15.1, exit="kill 1, exit -9")
                self.data["starts"].append([victim, "started 2", t + 33])
                pids = {**pids, victim: dict(pid=2, exit=None)}
            r["after"] = pids
            self.data["rounds"].append(r)
            for n in "abc":
                actor = f"ledger/new{i}{n}"
                self.data["actors"].append(actor)
                self.logs[actor], self.rows[actor] = [], []
                self.write(actor, t + 33.5, t + 34, n)
        last = self.data["rounds"][-1]["recovered"]
        self.logs["ledger/g0"].append((last, f"told {last - 1} {last} b " + ",".join(f"{s}:{op}" for s, op in self.rows["ledger/g0"])))
        self.data["ended"] = last + 5
        for i, phase in enumerate(trouble_check.PHASES[:4]):
            self.read(phase, last + 10 + 2 * i, None if phase == "bucket1" else phase)
        for i, n in enumerate("abc"):
            for actor in self.data["actors"]:
                self.write(actor, last + 20 + i, last + 20.5 + i, n, lane="last" + n)
        self.read("bucket2", last + 30)
        self.samples = [dict(node=n, at=at + 0.1, took=0.01, resident=110, answers=40 if self.during(at) else 0,
                             bytes=HELD if self.during(at) else 0, rss=200 << 20, peak=210 << 20, unknown=dict(upload_failed=at, lease_lost=0))
                        for at in range(10, int(last) + 20) for n in "abc"
                        if not (n == "b" and 120 + 15 <= at < 120 + 33)]

    def during(self, at):
        return any(r["held"] <= at <= r["pass"] for r in self.data["rounds"])

    def write(self, actor, sent, done, node, what=None, keep=True, lane="0"):
        """One write and its end; `what`: no number, but this."""
        self.count += 1
        op = f"{actor.split('/')[1]}-{lane}-{self.count}"
        if keep:
            self.rows[actor].append((len(self.rows[actor]) + 1, op))
        self.logs[actor] += [(sent, f"sent {sent} {op} {node}"),
                             (done, f"done {done} {op} {node} {what or ('ok' if actor[0] == 'b' else len(self.rows[actor]))}")]
        return op

    def read(self, phase, at, via=None):
        self.data["reads"][phase] = dict(at=at, via=via, errors={}, done=at + 1)
        for actor, rows in self.rows.items():
            path = self.file(phase, actor)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"{len(rows)}\n" if actor[0] == "b" else "".join(f"{s} {op}\n" for s, op in rows))

    def file(self, phase, actor):
        return self.run / phase / f"{actor}.txt"

    def expect(self, code=0, reason="PASS", bound=None):
        (self.run / "trial.json").write_text(json.dumps(self.data))
        (self.run / "samples.jsonl").write_text("".join(json.dumps(s) + "\n" for s in self.samples))
        for actor, lines in self.logs.items():
            (self.run / f"{actor.replace('/', '-')}.log").write_text("".join(line + "\n" for _, line in sorted(lines, key=lambda x: x[0])))
        with contextlib.redirect_stdout(io.StringIO()) as out:
            actual = trouble_check.report(self.run, bound)
        self.assertEqual(actual, code, out.getvalue())
        self.assertEqual(out.getvalue().splitlines()[-1], {0: "", 1: "FAIL ", 3: "VOID "}[code] + reason)
        return out.getvalue()

    def test_green(self):
        said = self.expect()
        self.assertIn(f"soak_metric trouble_held_bytes_peak_a {HELD} bytes", said)
        self.assertIn(f"soak_metric trouble_resident_bytes_peak_a {210 << 20} bytes", said)
        self.assertNotIn("trouble_room_bytes", said)
        self.assertNotIn("gate bound", said)

    def test_room_is_told_where_a_node_has_it(self):
        for s in self.samples:
            s["room"] = 5 if s["answers"] else 64
        self.assertIn("soak_metric trouble_room_bytes_c 5..64 bytes", self.expect())

    def test_the_bound_is_judged_when_given(self):
        self.expect(bound=HELD)
        self.expect(1, "bound", bound=HELD - 1)

    # Lost writes.
    def test_a_lost_write(self):
        path = self.file("bucket2", "ledger/g0")
        path.write_text("".join(path.read_text().splitlines(True)[:-1]))
        self.expect(1, "acknowledged write missing")

    def test_a_lost_strict_write(self):
        path = self.file("bucket2", "strict/x0")
        path.write_text("".join(path.read_text().splitlines(True)[:-1]))
        self.expect(1, "acknowledged write missing")

    def test_a_lost_write_of_a_large_answer(self):
        # Some of those sent ended "unknown": such a count may be lower by them, and by no more.
        acked = sum(line.endswith(" ok") for _, line in self.logs["big/l0"])
        self.assertLess(acked, len(self.rows["big/l0"]))
        self.file("bucket2", "big/l0").write_text(f"{acked}\n")
        self.expect()
        self.file("bucket2", "big/l0").write_text(f"{acked - 1}\n")
        self.expect(1, "acknowledged write missing")

    def test_a_count_of_writes_never_sent(self):
        self.file("bucket2", "big/l0").write_text("99\n")
        self.expect(1, "ledger")

    def test_a_last_write_that_is_not_taken(self):
        self.logs["strict/x0"] = [(at, line.replace("lastc", "0")) for at, line in self.logs["strict/x0"]]
        path = self.file("bucket2", "strict/x0")
        path.write_text(path.read_text().replace("lastc", "0"))
        self.expect(1, "last write")

    def test_another_number(self):
        for phase in trouble_check.PHASES:
            path = self.file(phase, "ledger/g1")
            one, two, *more = path.read_text().splitlines()
            path.write_text("\n".join([f"1 {two.split()[1]}", f"2 {one.split()[1]}", *more]) + "\n")
        self.expect(1, "acknowledged write missing")

    def test_a_row_told_to_a_reader_is_lost(self):
        at, line = self.logs["ledger/g0"][-7]
        self.assertTrue(line.startswith("told"))
        self.logs["ledger/g0"][-7] = (at, line + ",99:g0-0-999")
        self.expect(1, "told row missing")

    # Early answers.
    def test_an_early_answer(self):
        # Written and read back everywhere: only the time tells that the bucket could not have it.
        for what in ("ledger/g0", "strict/x0", "big/l0"):
            with self.subTest(what):
                lines = self.logs[what]
                op = lines[4][1].split()[2]
                number = next((s for s, o in self.rows[what] if o == op), "ok") if what[0] != "b" else "ok"
                was, lines[5] = lines[5], (26, f"done 26 {op} a {number}")
                self.expect(1, "answer before its write")
                lines[5] = was

    def test_an_early_reading(self):
        op = self.logs["ledger/g0"][4][1].split()[2]
        seq = next(s for s, o in self.rows["ledger/g0"] if o == op)
        self.logs["ledger/g0"].append((25, f"told 24 25 b {seq}:{op}"))
        self.expect(1, "answer before its write")

    def test_a_stale_reading(self):
        seq, op = self.rows["ledger/g0"][0]
        self.logs["ledger/g0"].append((60, f"told 59 60 b {seq}:{op}"))
        self.expect(1, "stale read")

    # Requests and nodes.
    def test_a_request_that_never_ends(self):
        self.logs["ledger/g0"].append((60, "sent 60 g0-0-998 a"))
        self.expect(1, "outcome")

    def test_a_connection_that_breaks_without_a_death(self):
        self.logs["ledger/g0"] += [(60, "sent 60 g0-0-998 a"), (61, "done 61 g0-0-998 - IncompleteReadError")]
        self.expect(1, "outcome")

    def test_a_held_answer_that_ends_as_an_error(self):
        self.logs["ledger/g0"] += [(25, "sent 25 g0-0-998 a"), (40, "done 40 g0-0-998 a http-500")]
        self.expect(1, "held answer ended otherwise")

    def test_a_refused_write_that_ran(self):
        at, line = self.logs["ledger/g0"][5]
        self.logs["ledger/g0"][5] = (at, line.replace("unknown", "not-run"))
        self.expect(1, "ran though refused")

    def test_a_node_that_does_not_serve_again(self):
        for actor, lines in self.logs.items():
            if actor.startswith(("ledger", "big")):
                lines[:] = [(at, line.replace(" a ", " c ") if line.startswith("done") and at > 150 else line) for at, line in lines]
        self.expect(1, "every node serves again")

    def test_a_node_that_had_to_be_restarted(self):
        self.data["rounds"][0]["after"] = {**self.data["rounds"][0]["after"], "c": dict(pid=7, exit=None)}
        self.expect(1, "no restart but of the killed node")

    def test_an_actor_that_stays_away(self):
        # Nothing acknowledged of what was sent between the first trouble and the second.
        lines = self.logs["strict/x0"]
        for i, (at, line) in enumerate(lines):
            if line.startswith("done") and 50 < at < 69:
                lines[i] = at, " ".join([*line.split()[:4], "unknown"])
        self.expect(1, "every actor takes a write again")

    # Nothing was tried.
    def test_a_trouble_that_met_nothing(self):
        for s in self.samples:
            s["answers"] = 0
        self.expect(3, "trouble met held answers")

    def test_a_trouble_that_met_small_answers_alone(self):
        for s in self.samples:
            s["bytes"] = min(s["bytes"], 80_000)
        self.expect(3, "trouble met held answers")

    def test_answers_held_no_longer_than_an_upload(self):
        for s in self.samples:
            if s["node"] == "c" and s["at"] > self.data["rounds"][1]["held"] + 1:
                s["answers"] = 0
        self.expect(3, "trouble met held answers")

    def test_no_write_was_stopped(self):
        self.data["rounds"][1]["stopped"]["a"] = 0
        self.expect(3, "trouble met held answers")

    def test_too_few_actors(self):
        for s in self.samples:
            s["resident"] = 99
        self.expect(3, "actors in memory")

    def test_a_lease_that_ran_out(self):
        for s in self.samples:
            s["unknown"]["lease_lost"] = int(s["at"] > 30)
        self.expect(3, "leases held")

    def test_samples_that_stop(self):
        self.samples = [s for s in self.samples if not (s["node"] == "a" and 30 < s["at"] < 37)]
        self.expect(3, "samples")

    def test_a_round_that_is_missing(self):
        self.data["plan"] = trouble.FULL
        self.expect(3, "rounds")

    def test_a_loss_beats_a_void_trial(self):
        for s in self.samples:
            s["answers"] = 0
        self.test_a_lost_write()

    def test_evidence_that_is_missing(self):
        del self.data["verify"]
        self.expect(1, "incomplete or malformed evidence: KeyError: 'verify'")


if __name__ == "__main__":
    unittest.main()
