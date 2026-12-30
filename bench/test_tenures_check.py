#!/usr/bin/env python3
"""Tests of bench/kill/tenures_check.py: a cell that keeps the contract passes, and
each way to break it is reported under its own gate."""

import contextlib
import io
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent / "kill"))
import tenures_check  # noqa: E402

T0 = 1_800_000_000
KILL = T0 + 1000


def iso(at):
    return tenures_check.datetime.datetime.fromtimestamp(at, tenures_check.datetime.timezone.utc).isoformat().replace("+00:00", "Z")


def lease(node, state, instance, written, seen, complete=False):
    return {"node": node, "at_ms": seen, "before_ms": seen - 300, "state": state, "instance": instance, "written_at_ms": written, "complete": complete}


def cell(run):
    """Every actor on node a, killed after 1,000 s; two writes before, one after."""
    for name in ("logs", "read/bucket1", "read/bucket2", "read/nodes/a", "read/nodes/b", "read/nodes/c"):
        (run / name).mkdir(parents=True)
    restored, owners, histories = [], {}, {}
    for class_, many in tenures_check.ACTORS.items():
        log, last = [], []
        for i in range(many):
            actor, rows = f"a{i}", []
            for n, (at, took) in enumerate(((T0, 0.1), (T0 + 900, 0.1), (KILL + 1, 17)), 1):
                log += [f"sent {at} {actor} g-{actor}-{n}", f"ack {at + took} {actor} g-{actor}-{n} {n}"]
                rows.append(f"{n} g-{actor}-{n}")
            for node in "abc":
                n = len(rows) + 1
                last += [f"sent {KILL + 200} {actor} last-{node}-{actor}", f"ack {KILL + 201} {actor} last-{node}-{actor} {n}"]
                rows.append(f"{n} last-{node}-{actor}")
            for folder in ("bucket1", "nodes/a", "nodes/b", "nodes/c", "bucket2"):
                (run / "read" / folder / class_).mkdir(exist_ok=True)
                held = rows if folder == "bucket2" else rows[:3]
                (run / "read" / folder / class_ / f"{actor}.txt").write_text("\n".join(held) + "\n")
            owners[f"{class_}/{actor}"] = "a"
            histories[f"{class_}/{actor}"] = {"snapshot": [["s", iso(KILL - 200)]], "wal": [80, ["w1", iso(KILL - 290)], ["w80", iso(KILL)]]}
            restored.append(f'INFO wasmkeep: restored the acquired actor app=kill/x actor=default/{class_}/{actor} generation=2 head=Some(3) segments=40 elapsed=320.5ms')
        (run / "logs" / f"{class_}.log").write_text("\n".join(log) + "\n")
        (run / "logs" / f"last-{class_}.log").write_text("\n".join(last) + "\n")
    for class_ in ("t", "tb"):
        (run / "logs" / f"{class_}.log").write_text(
            f"sent {T0} f0 flush-0-1\nack {T0} f0 flush-0-1 1\nsent {T0} f0 cut-0-2\nerr {T0} f0 cut-0-2 http-200:err:not_durable:_still_uploading\n"
            f"sent {T0} f0 look-0-3\nack {T0} f0 look-0-3 2\nsent {T0} f0 flush-0-4\nack {T0} f0 flush-0-4 3\n")
        for folder in ("bucket1", "nodes/a", "nodes/b", "nodes/c", "bucket2"):
            (run / "read" / folder / class_).mkdir()
            (run / "read" / folder / class_ / "f0.txt").write_text("durable 0\nplain 3\nfired 0\n")
    listed = {folder.name: sorted(f.stem for f in folder.glob("*.txt")) for folder in (run / "read/bucket1").iterdir() if folder.is_dir()}
    (run / "read/bucket1/actors.json").write_text(json.dumps(listed))
    nodes = {n: {'unproven_actors state="stuck"': 0} for n in "abc"}
    apps = {app: {"floor": "0.28", "live": 3, "say": 3, "heads": True} for app in ("kill/main", "kill/held")}
    (run / "rule.jsonl").write_text(json.dumps({"at": 0, "nodes": nodes, "apps": apps}) + "\n")
    (run / "node-a.log").write_text("2027-01-15T08:00:00Z WARN replication failed; giving the actor up app=kill/main actor=t/f0 reason=an upload was interrupted\n")
    # Node a is killed and follows itself 15.1 s after its last lease; b stops completely.
    ms = KILL * 1000
    leases = [lease("a", "live", "aaaa", ms, ms + 200), lease("a", "live", "cccc", ms + 15100, ms + 15300)]
    for node in ("b", "held-b"):
        leases += [lease(node, "released", "bbbb", ms + 3000, ms + 5000, True), lease(node, "live", "dddd", ms + 7000, ms + 7100)]
    (run / "leases.jsonl").write_text("".join(json.dumps(x) + "\n" for x in leases))
    with open(run / "node-a.log", "a") as log:
        log.write(f"{iso(KILL + 0.076)} INFO no other process runs node id a: ready to take actors\n")
        log.write(f"{iso(KILL + 2)} INFO checking that no other process runs node id a; ready in about 13 s wait_ms=13000\n")
        log.write(f"{iso(KILL + 15.2)} INFO no other process runs node id a: ready to take actors\n")
    restored.append(f"{iso(KILL + 6)} INFO checking that no other process runs node id b; ready in about 0 s wait_ms=0")
    (run / "node-b.log").write_text("\n".join(restored) + "\n")
    (run / "node-c.log").write_text("")
    for node in "abc":
        (run / f"events-{node}.jsonl").write_text('{"at_ms": 1, "event": "start", "pid": 1}\n')
    (run / "verify.log").write_text("fine\nverify-exit=0\n")
    actions = [("begin", {"action": "kill a"}), ("kill", {"node": "a"}), ("kill done", {"node": "a", "said": "kill 1, exit -9"}),
               ("start", {"node": "a"}), ("ready", {"node": "a", "seconds": {"kill/main": 16.0}}), ("stop", {"node": "b"}), ("stop done", {"node": "b", "said": "stop 2, exit 0"}), ("start", {"node": "b"}),
               ("ready", {"node": "b", "seconds": {"kill/main": 4.0}}), ("end", {"action": "kill a"}),
               ("early", {"nodes": {"a": {"read": 0}, "b": {"read": 9, "used": 8}, "c": "TimeoutError"}})]
    (run / "actions.jsonl").write_text("".join(json.dumps({"at_ms": (KILL + n) * 1000, "what": w, **more}) + "\n" for n, (w, more) in enumerate(actions)))
    calls = [{"node": "b", "from": "b", "after": False, "status": 503, "body": "signature made before this node started", "at_ms": 1}, {"node": "b", "from": "c", "after": True, "status": 200, "body": "200:2", "at_ms": 2}]
    (run / "calls.jsonl").write_text("".join(json.dumps(c) + "\n" for c in calls))
    (run / "actors.jsonl").write_text(json.dumps({"at_ms": KILL * 1000, "nodes": "a", "owners": owners, "histories": histories}) + "\n")


def change(path, old, new):
    text = path.read_text()
    assert old in text, (path, old)
    path.write_text(text.replace(old, new, 1))


class TenuresCheck(unittest.TestCase):
    def judged(self, *changes, remove=None, soon=0):
        """(gates failed, conditions not met) of the cell after these changes."""
        with tempfile.TemporaryDirectory() as folder:
            run = pathlib.Path(folder)
            cell(run)
            for path, old, new in changes:
                change(run / path, old, new)
            if remove:
                (run / remove).unlink()
            with contextlib.redirect_stdout(io.StringIO()):
                verdict = tenures_check.judge(run, 300, 1, 1, soon)
            return verdict.failed, verdict.void

    def test_the_contract_kept_passes(self):
        self.assertEqual(self.judged(), ([], []))

    def test_a_lost_write(self):
        failed, _ = self.judged(("read/nodes/b/ledgerh/a7.txt", "3 g-a7-3\n", ""))
        self.assertEqual(failed, ["ledgerh, nodes b"])

    def test_a_lost_last_write(self):
        failed, _ = self.judged(("read/bucket2/hledger/a7.txt", "6 last-c-a7\n", ""))
        self.assertEqual(failed, ["hledger, bucket after the stop"])

    def test_an_actor_that_does_not_answer(self):
        failed, _ = self.judged(remove="read/nodes/c/hledgerb/a3.txt")
        self.assertEqual(failed, ["hledgerb answers, nodes c", "no actor that a node does not open", "whatever verify calls whole answered"])

    def test_a_write_acknowledged_too_late_or_never(self):
        late = f"ack {KILL + 18} a2 g-a2-3 3"
        failed, _ = self.judged(("logs/ledgerb.log", late, f"ack {KILL + 122} a2 g-a2-3 3"))
        self.assertEqual(failed, ["ledgerb, every write acknowledged within 120 s"])
        failed, _ = self.judged(("logs/ledgerb.log", late, f"err {KILL + 18} a2 g-a2-3 timeout"))
        self.assertEqual(failed, ["ledgerb, every write acknowledged within 120 s"])

    def test_a_last_write_refused(self):
        failed, _ = self.judged(("logs/last-ledger.log", f"ack {KILL + 201} a2 last-b-a2 5", f"err {KILL + 201} a2 last-b-a2 http-503"))
        self.assertEqual(failed, ["ledger, one more write through every node"])

    def test_a_flush_that_lied(self):
        lied = ["flush in t: what it said is durable"]
        failed, _ = self.judged(("read/bucket2/t/f0.txt", "plain 3", "plain 2"))
        self.assertEqual(failed, lied)
        # One that wrote and says no more; one that did not write and says less.
        failed, _ = self.judged(("logs/t.log", "ack 1800000000 f0 flush-0-4 3", "ack 1800000000 f0 flush-0-4 2"))
        self.assertEqual(failed, lied)
        failed, _ = self.judged(("logs/t.log", "look-0-3 2", "look-0-3 0"))
        self.assertEqual(failed, lied)
        # The write of the cut flush, told by the look after it, is gone.
        failed, _ = self.judged(("logs/tb.log", "sent 1800000000 f0 flush-0-4\nack 1800000000 f0 flush-0-4 3\n", ""),
                                ("read/nodes/b/tb/f0.txt", "plain 3", "plain 1"), *(
                                    (f"read/{f}/tb/f0.txt", "plain 3", "plain 2") for f in ("bucket1", "bucket2", "nodes/a", "nodes/c")))
        self.assertEqual(failed, ["flush in tb: what it said is durable"])

    def test_too_much_to_replay(self):
        failed, _ = self.judged(("node-b.log", "ledgerh/a5 generation=2 head=Some(3) segments=40", "ledgerh/a5 generation=2 head=Some(3) segments=129"))
        self.assertEqual(failed, ["peer-held, segments to replay"])

    def test_a_lease_taken_too_early(self):
        gate = ["no lease taken before the one before it ran out"]
        # By the bucket; and by what the node says, though its lease is dated later.
        failed, _ = self.judged(("leases.jsonl", f'"written_at_ms": {KILL * 1000 + 15100}', f'"written_at_ms": {KILL * 1000 + 14900}'))
        self.assertEqual(failed, gate)
        failed, _ = self.judged(("node-a.log", iso(KILL + 15.2), iso(KILL + 9)))
        self.assertEqual(failed, gate)
        # A write of the killed process that lands late moves the date.
        late = json.dumps(lease("a", "live", "aaaa", KILL * 1000 + 900, KILL * 1000 + 6000))
        failed, _ = self.judged(("leases.jsonl", '{"node": "a", "at_ms": ' + str(KILL * 1000 + 15300), late + '\n{"node": "a", "at_ms": ' + str(KILL * 1000 + 15300)))
        self.assertEqual(failed, gate)

    def test_a_start_that_waited_for_nothing(self):
        failed, _ = self.judged(("node-b.log", "wait_ms=0", "wait_ms=9000"))
        self.assertEqual(failed, ["a start after a complete stop waits for nothing"])

    def test_no_complete_stop_or_nobody_looking_makes_the_cell_void(self):
        stop = json.dumps(lease("b", "released", "bbbb", KILL * 1000 + 3000, KILL * 1000 + 5000, True))
        failed, void = self.judged(("leases.jsonl", stop, stop.replace("true", "false")))
        self.assertEqual((failed, void), (["no lease taken before the one before it ran out"], ["complete stops"]))
        _, void = self.judged(("leases.jsonl", f'"before_ms": {KILL * 1000 + 15000}', f'"before_ms": {KILL * 1000 + 9000}'))
        self.assertEqual(void, ["the leases were read all the time"])

    def test_a_stop_soon_after_a_start_has_to_be_complete(self):
        first = json.dumps({"at_ms": KILL * 1000, "what": "begin", "action": "kill a"})
        young = ("actions.jsonl", first, json.dumps({"at_ms": (KILL - 25) * 1000, "what": "start", "node": "b"}) + "\n" + first)
        old = (young[0], first, young[2].replace(str(KILL - 25), str(KILL - 65)))
        self.assertEqual(self.judged(young, soon=1), ([], []))
        self.assertEqual(self.judged(old, soon=1), ([], ["complete stops soon after a start"]))
        stop = json.dumps(lease("b", "released", "bbbb", KILL * 1000 + 3000, KILL * 1000 + 5000, True))
        cut = ("leases.jsonl", stop, stop.replace("true", "false"))
        self.assertIn("a stop soon after a start is complete", self.judged(young, cut, soon=1)[0])
        # What the bucket did not answer may still land: such a stop has to say so.
        said = ("node-b.log", "wait_ms=0", f"wait_ms=0\n{iso(KILL)} WARN app=kill/main a request got no answer")
        failed, void = self.judged(young, cut, said, soon=1)
        self.assertNotIn("a stop soon after a start is complete", failed)
        self.assertIn("complete stops soon after a start", void)

    def test_a_ready_node_that_refuses_a_call(self):
        failed, void = self.judged(("calls.jsonl", "200:2", "err:503 signature made before this node started"))
        self.assertEqual((failed, void), (["a node that is ready takes its peers' calls"], ["calls to nodes just ready"]))

    def test_a_node_that_ended_by_itself(self):
        failed, _ = self.judged(("events-c.jsonl", '"start"', '"exit-unasked"'))
        self.assertEqual(failed, ["no node stopped by itself"])

    def test_young_tenures_make_the_cell_void(self):
        with tempfile.TemporaryDirectory() as folder:
            run = pathlib.Path(folder)
            cell(run)
            look = json.loads((run / "actors.jsonl").read_text())
            for i in range(48):
                # Something of the tenure's first minute is still there.
                look["histories"][f"ledgerh/a{i}"]["wal"][1][1] = iso(T0 + 30)
            (run / "actors.jsonl").write_text(json.dumps(look) + "\n")
            with contextlib.redirect_stdout(io.StringIO()):
                verdict = tenures_check.judge(run, 300, 1, 1)
        self.assertEqual((verdict.failed, verdict.void), ([], ["old tenures, action 1 on a"]))

    def test_no_event_cut_makes_the_cell_void(self):
        _, void = self.judged(("node-a.log", "interrupted", "fine"))
        self.assertEqual(void, ["flush in t: answers, and flushes cut"])

    def test_a_fresh_answer_after_each_fault(self):
        faults = [("a", 1000, 1100), ("cd", 51000, 51100)]
        # No request at all for one actor. Another gets an old answer,
        # then a new one only after the second death.
        took = [(1, "a0", 1, 2), (1, "a0", 52, 53), (1, "a1", 2, 3), (1, "a1", 171, 172)]
        verdict = tenures_check.check.Verdict()
        with contextlib.redirect_stdout(io.StringIO()) as output:
            tenures_check.again(verdict, faults, "ledgerh", {"a0", "a1", "a2"}, took)
        self.assertEqual(len(verdict.failed), 2)
        self.assertIn("missing: ['a0', 'a2']", output.getvalue())
        self.assertIn("missing: ['a1', 'a2']", output.getvalue())


def controls(run):
    """Break copies of a passing six-node run. Require the intended failure each time."""
    command = [sys.executable, "-I", tenures_check.__file__, "--six"]
    subprocess.run([*command, run], check=True, stdout=subprocess.DEVNULL)
    for fault in ("lost", "metrics", "silent"):
        with tempfile.TemporaryDirectory(dir=run.parent) as folder:
            copy = pathlib.Path(folder)
            for name in ("read", "logs"):
                shutil.copytree(run / name, copy / name)
            for name in ("actions.jsonl", "rule.jsonl", "verify.log", *(f"events-{n}.jsonl" for n in "abcdef")):
                shutil.copyfile(run / name, copy / name)
            if fault == "lost":
                look = [a for a in tenures_check.rows(copy / "actions.jsonl") if a["what"] == "before"][-1]
                actor = next(a for a, pair in look["records"].items() if set(pair) == {"c", "d"})
                path = copy / "read/nodes/f" / f"{actor}.txt"
                path.write_text("".join(path.read_text().splitlines(True)[:-1]))
                gate = "ledgerh, nodes f"
            elif fault == "metrics":
                path = copy / "rule.jsonl"
                rows = tenures_check.rows(path)
                del rows[-1]["nodes"]["e"]
                path.write_text("".join(json.dumps(row) + "\n" for row in rows))
                gate = "final metrics from every node"
            else:
                at = max(a["at_ms"] for a in tenures_check.rows(copy / "actions.jsonl") if a["what"] == "kill")
                path = copy / "logs/hledgerb.log"
                lines = path.read_text().splitlines(True)
                path.write_text("".join(line for line in lines if not (
                    line.startswith("ack ") and line.split()[2] == "a2" and float(line.split()[1]) * 1000 > at)))
                gate = "hledgerb, every actor acknowledges within 120 s after cd"
            result = subprocess.run([*command, copy], capture_output=True, text=True)
            if result.returncode != 1 or f"gate {gate}: FAIL" not in result.stdout:
                sys.exit(result.stdout + result.stderr)
            print(f"{fault}: rejected by {gate}")


if __name__ == "__main__":
    if sys.argv[1:2] == ["--six"]:
        controls(pathlib.Path(sys.argv[2]))
    else:
        unittest.main()
