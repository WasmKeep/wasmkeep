#!/usr/bin/env python3
"""Tests of bench/kill/tenures_check.py: a cell that keeps the contract passes, and
each way to break it is reported under its own gate."""

import contextlib
import io
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent / "kill"))
import tenures_check  # noqa: E402

T0 = 1_800_000_000
KILL = T0 + 1000


def iso(at):
    return tenures_check.datetime.datetime.fromtimestamp(at, tenures_check.datetime.timezone.utc).isoformat().replace("+00:00", "Z")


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
    (run / "node-a.log").write_text("2027-01-15T08:00:00Z WARN replication failed; giving the actor up app=kill/main actor=t/f0 reason=an upload was interrupted\n")
    (run / "node-b.log").write_text("\n".join(restored) + "\n")
    (run / "node-c.log").write_text("")
    for node in "abc":
        (run / f"events-{node}.jsonl").write_text('{"at_ms": 1, "event": "start", "pid": 1}\n')
    (run / "verify.log").write_text("fine\nverify-exit=0\n")
    actions = [("begin", {"action": "kill a"}), ("kill", {"node": "a"}), ("kill done", {"node": "a", "said": "kill 1, exit -9"}),
               ("start", {"node": "a"}), ("ready", {"node": "a", "seconds": {"kill/main": 16.0}}), ("stop", {"node": "b"}), ("start", {"node": "b"}),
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
    def judged(self, *changes, remove=None):
        """(gates failed, conditions not met) of the cell after these changes."""
        with tempfile.TemporaryDirectory() as folder:
            run = pathlib.Path(folder)
            cell(run)
            for path, old, new in changes:
                change(run / path, old, new)
            if remove:
                (run / remove).unlink()
            with contextlib.redirect_stdout(io.StringIO()):
                verdict = tenures_check.judge(run, 300, 1, 1)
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
        self.assertEqual(failed, ["hledgerb answers, nodes c", "whatever verify calls whole answered"])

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

    def test_a_start_that_waited(self):
        failed, _ = self.judged(("actions.jsonl", "4.0", "15.2"))
        self.assertEqual(failed, ["a start after a complete stop waits for nothing"])

    def test_a_stop_that_was_not_complete(self):
        said = f'{iso(KILL + 5)} INFO the stop was not complete: a node started again waits\n'
        failed, void = self.judged(("node-b.log", "INFO wasmkeep", said + "INFO wasmkeep"), ("actions.jsonl", "4.0", "15.2"))
        self.assertEqual((failed, void), ([], ["starts right after a complete stop"]))
        waits = ["a start at once after a kill, or a stop that was not complete, waits"]
        failed, _ = self.judged(("node-b.log", "INFO wasmkeep", said + "INFO wasmkeep"))
        self.assertEqual(failed, waits)
        failed, _ = self.judged(("actions.jsonl", "16.0", "2.0"))
        self.assertEqual(failed, waits)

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


if __name__ == "__main__":
    unittest.main()
