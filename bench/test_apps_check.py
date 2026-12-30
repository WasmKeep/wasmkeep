#!/usr/bin/env python3
"""Tests of bench/kill/apps_check.py: a cell that keeps the contract passes, and each way
to break it is reported under its own line."""

import contextlib
import io
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent / "kill"))
import apps  # noqa: E402
import apps_check  # noqa: E402

T0 = 1_800_000_000  # a whole minute
KILL = T0 + 180


def put(path, *rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as out:
        out.writelines((row if isinstance(row, str) else json.dumps(row)) + "\n" for row in rows)


def cell(run):
    """Four minutes, one kill at three: every actor wrote twice, once with a file; every
    job ran each minute but one, whose date the kill cost, and one run was delivered twice."""
    for app, short in apps.APPS.items():
        for mode in apps.MODES:
            class_ = f"{short}-{mode}"
            for i in range(apps.ACTORS):
                actor = f"a{i}"
                ops = [f"{class_}-{actor}-{n}" for n in (1, 2)]
                for n, op in enumerate(ops, 1):
                    put(run / "logs" / f"{class_}.log", f"sent {T0 + n * 90} {actor} {op}", f"ack {T0 + n * 90 + 9} {actor} {op} {n}")
                put(run / "sizes.jsonl", {"app": app, "actor": f"{class_}/{actor}", "id": ops[0], "bytes": 900})
                put(run / "files.jsonl", {"node": "a", "id": ops[0], "bytes": 900, "whole": True})
                for folder in ("nodes/a", "nodes/b", "nodes/c", "bucket"):
                    put(run / "read" / folder / class_ / f"{actor}.txt", *(f"{n} {op}" for n, op in enumerate(ops, 1)))
                found = [app] if app == "open" else []
                put(run / "scan.jsonl", {"key": f"state/kill/{app}/actors/{class_}/{actor}/wal/1", "found": found, "bytes": 99, "sealed": not found},
                    {"key": f"state/kill/{app}/blobs/77/{class_}/{actor}", "found": found, "bytes": 99, "sealed": not found})
        jobs = []
        for name in [*(f"each-{n:02}" for n in range(apps.JOBS)), "hand"]:
            base = run / "read/bucket" / f"{short}-runs" / name
            manual = int(name == "hand")
            for minute in (1, 2, 4):
                at = (T0 + 60 * minute) * 1000 + 7 * manual
                put(base.with_suffix(".runs"), f"{app}-{name}-{minute} {name} {at} {manual} 1")
                put(base.with_suffix(".deliveries"), *[f"{app}-{name}-{minute} 1 {at}"] * (1 + (minute == 4 and name == "each-03")))
            jobs.append({"name": name, "missed": 1 - manual, "active": None, "last": {"failed": False}})
            put(run / "scan.jsonl", {"key": f"state/kill/{app}/actors/{short}-runs/{name}/wal/1", "found": [app] if app == "open" else [], "bytes": 9, "sealed": app == "sealed"})
        for n in (1, 2, 3):
            put(run / "hand.jsonl", {"app": app, "id": f"h{n}", "accepted": True, "duplicate": True})
        shown = json.loads((run / "jobs.json").read_text()) if (run / "jobs.json").exists() else {}
        (run / "jobs.json").write_text(json.dumps({**shown, app: jobs}))
        put(run / f"files-{app}.json", {"files": 12, "marked_files": 12 if app == "sealed" else 0})
        put(run / f"verify-{app}.log", "fine", "verify-exit=0")
    nodes = {n: {'unproven_actors state="stuck"': 0} for n in "abc"}
    status = {app: {"floor": "0.28", "live": 3, "say": 3, "heads": True} for app in ("kill/open", "kill/sealed")}
    put(run / "rule.jsonl", json.dumps({"at": 0, "nodes": nodes, "apps": status}))
    put(run / "scan.jsonl", {"round": 3, "last": True})
    put(run / "keyless.jsonl", {"exit": 1, "said": "needs a key"})
    put(run / "flood.jsonl", {"node": "a", "seconds": 20, "told": {"200": 870, "429": 5000}})
    for node in "abc":
        put(run / f"events-{node}.jsonl", {"at_ms": 1, "event": "start", "pid": 1})
    put(run / "events-a.jsonl", {"at_ms": KILL * 1000, "event": "kill", "pid": 1}, {"at_ms": KILL * 1000, "event": "exit", "code": -9})


class AppsCheck(unittest.TestCase):
    def judged(self, *changes):
        """(gates failed, conditions not met) after these changes: (file, old, new), or a file to remove."""
        with tempfile.TemporaryDirectory() as folder:
            run = pathlib.Path(folder)
            cell(run)
            for path, *how in changes:
                if not how:
                    (run / path).unlink()
                    continue
                text = (run / path).read_text(encoding="utf-8")
                assert how[0] in text, (path, how[0])
                (run / path).write_text(text.replace(how[0], how[1], 1), encoding="utf-8")
            with contextlib.redirect_stdout(io.StringIO()):
                verdict = apps_check.judge(run, 1, 40, 80, 2)
            return verdict.failed, verdict.void

    def test_the_contract_kept_passes(self):
        self.assertEqual(self.judged(), ([], []))

    def test_both_apps_must_be_seen(self):
        self.assertEqual(self.judged(("rule.jsonl", "kill/sealed", "kill/other"))[0],
                         ["kill/sealed goes by its ownership records"])

    def test_a_lost_write_and_an_actor_that_cannot_be_read(self):
        gate = "s-strict (sealed, strict), bucket after the stop"
        self.assertEqual(self.judged(("read/bucket/s-strict/a1.txt", "2 s-strict-a1-2\n", ""))[0], [gate])
        self.assertEqual(self.judged(("read/bucket/s-strict/a1.txt",))[0], [gate])
        self.assertEqual(self.judged(("read/nodes/b/o-held/a0.txt", "2 o-held-a0-2", "2 o-held-a0-1"))[0], ["o-held (open, peer-held), nodes b"])

    def test_an_actor_away_too_long(self):
        self.assertEqual(self.judged(("logs/s-held.log", f"ack {T0 + 189} a3", f"ack {T0 + 389} a3"))[0],
                         ["s-held, every actor acknowledges again within 120 s"])

    def test_a_file_that_is_not_whole_or_was_not_read(self):
        self.assertEqual(self.judged(("files.jsonl", '"whole": true', '"whole": false'))[0], ["open, every file whole through a node"])
        self.assertEqual(self.judged(("files.jsonl", '"id": "s-batched-a2-1"', '"id": "x"'))[0], ["sealed, every file whole through a node"])

    def test_text_in_the_clear(self):
        clear = '"found": [], "bytes": 99'
        self.assertEqual(self.judged(("scan.jsonl", clear, clear.replace("[]", '["sealed"]')))[0], ["nothing of the encrypted app in the clear"])
        self.assertEqual(self.judged(("scan.jsonl", '"bytes": 99, "sealed": true', '"bytes": 99, "sealed": false'))[0],
                         ["all state and files of the encrypted app begin as sealed"])
        self.assertEqual(self.judged(("files-sealed.json", '"marked_files": 12', '"marked_files": 11'))[0], ["sealed, files that begin as sealed"])
        self.assertEqual(self.judged(("keyless.jsonl", '"exit": 1', '"exit": 0'))[0], ["no state of the encrypted app without its key"])

    def test_a_scan_that_shows_nothing_is_void(self):
        self.assertEqual(self.judged(("scan.jsonl", '{"key": "state/kill/open/blobs/77/o-strict/a0", "found": ["open"]', '{"key": "state/kill/open/blobs/77/o-strict/a0", "found": []')),
                         ([], ["the scan finds what is in the clear"]))
        self.assertEqual(self.judged(("scan.jsonl", '"last": true', '"last": false')), ([], ["the scan ended with every object read"]))

    def test_a_planned_date_twice(self):
        date = (T0 + 120) * 1000
        failed, _ = self.judged(("read/bucket/s-runs/each-05.runs", f"each-05 {date}", f"each-05 {date - 60_000}"))
        self.assertIn("sealed, each planned date has one run at most", failed)

    def test_a_run_that_was_begun_and_not_recorded(self):
        failed, _ = self.judged(("read/bucket/o-runs/each-07.runs", f"open-each-07-4 each-07 {(T0 + 240) * 1000} 0 1\n", ""))
        self.assertEqual(failed, ["open, every run that began is recorded, of its own job"])

    def test_a_date_without_a_run(self):
        line = "open, a date without a run is one that a kill cost, and is counted"
        self.assertEqual(self.judged(("jobs.json", '"missed": 1', '"missed": 0'))[0], [line])
        early = [("events-a.jsonl", f'"at_ms": {KILL * 1000}, "event": "kill"', f'"at_ms": {(KILL + 400) * 1000}, "event": "kill"')]
        self.assertEqual(self.judged(*early)[0], [line, line.replace("open", "sealed")])

    def test_a_job_that_failed_or_is_silent(self):
        self.assertEqual(self.judged(("jobs.json", '"failed": false', '"failed": true'))[0], ["open, no job failed or still runs"])
        self.assertEqual(self.judged(("read/bucket/s-runs/each-00.runs",))[0], ["sealed, every job readable"])

    def test_a_run_by_hand_twice_or_never(self):
        extra = ("read/bucket/o-runs/hand.runs", "open-hand-1 hand", f"open-hand-9 hand {(T0 + 99) * 1000} 1 1\nopen-hand-1 hand")
        said = ("read/bucket/o-runs/hand.deliveries", "open-hand-1 1", "open-hand-9 1 5\nopen-hand-1 1")
        self.assertEqual(self.judged(extra, said)[0], ["open, a run asked for by hand runs once"])
        self.assertEqual(self.judged(("hand.jsonl", '"duplicate": true', '"duplicate": false'))[0], ["open, a run asked for by hand runs once"])

    def test_a_limit_that_lets_more_through_or_hits_the_other_app(self):
        self.assertEqual(self.judged(("flood.jsonl", '"200": 870', '"200": 930'))[0], ["no node lets more through than the app's limit"])
        self.assertEqual(self.judged(("flood.jsonl", '"429": 5000', '"429": 0')), ([], ["floods over the limit"]))
        self.assertEqual(self.judged(("logs/s-strict.log", "ack ", f"err {T0} a0 s-strict-a0-1 http-429\nack "))[0],
                         ["s-strict, no request refused for the other app's flood"])

    def test_no_run_cut_a_node_that_ended_by_itself_and_a_bucket_that_is_not_whole(self):
        once = [(f"read/bucket/{s}-runs/each-03.deliveries", f"{a}-each-03-4 1 {(T0 + 240) * 1000}\n", "") for a, s in apps.APPS.items()]
        self.assertEqual(self.judged(*once), ([], ["runs that a kill cut"]))
        self.assertEqual(self.judged(("events-b.jsonl", '"start"', '"exit-unasked"'))[0], ["no node stopped by itself"])
        self.assertEqual(self.judged(("verify-sealed.log", "exit=0", "exit=1"))[0], ["sealed, cluster verify --deep"])

    def test_the_files_are_as_the_actor_writes_them(self):
        text = apps.content("sealed", "x", 70_000)
        self.assertEqual((len(text), text[:32], text[65_536:65_552]), (70_000, "000000000000000\nWKKILL-sealed-x\n", "000000000000001\n"))


if __name__ == "__main__":
    unittest.main()
