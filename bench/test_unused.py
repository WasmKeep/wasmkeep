"""Tests for bench/kill/unused.py (run by scripts/check.sh)."""

import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent / "kill"))
import unused  # noqa: E402

FOLDERS = ("bucket1", "nodes/a", "nodes/b", "nodes/c", "bucket2")


class Verdict(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.run_ = pathlib.Path(folder.name)
        (self.run_ / "logs").mkdir()
        lines = []
        for class_ in unused.CLASSES:
            for actor in (f"u{i}" for i in range(unused.ACTORS)):
                ids = [f"{class_}-{actor}-{n}" for n in range(unused.IDS)]
                lines += [f"ack 1.0 {class_}/{actor} {op} {n + 1}" for n, op in enumerate(ids)]
                for name in FOLDERS:
                    path = self.run_ / "read" / name / class_ / f"{actor}.txt"
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text("".join(f"{n + 1} {op}\n" for n, op in enumerate(ids)))
        (self.run_ / "logs/unused.log").write_text("\n".join(lines) + "\n")
        self.counts(a=[0, 4], b=[0, 7], c=[0, 0])
        self.removed(a=[f"{c}/u{i}" for c in unused.CLASSES for i in range(0, 10)], b=["ledger/u10"])

    def removed(self, **nodes):
        for node, actors in nodes.items():
            (self.run_ / f"node-{node}.log").write_text("".join(
                f'2026-01-01T00:00:00Z  INFO wasmkeep_server::actor::reclaim: reclaimed local files app=kill/main actor={a} bytes=40988 reason="unused"\n'
                for a in actors))

    def counts(self, **nodes):
        rows = [{"at": 1, "node": n, "removed": x} for n, counts in nodes.items() for x in counts]
        (self.run_ / "unused.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))

    def result(self):
        return unused.verdict(self.run_)[0]

    def test_all_there_and_copies_removed(self):
        self.assertEqual(self.result(), "PASS")

    def test_a_write_missing_in_one_reading_fails(self):
        path = self.run_ / "read/nodes/b/ledgerh/u3.txt"
        path.write_text("".join(path.read_text().splitlines(True)[:-1]))
        self.assertEqual(self.result(), "FAIL")

    def test_an_actor_nobody_could_read_fails(self):
        (self.run_ / "read/bucket2/ledger/u0.txt").unlink()
        self.assertEqual(self.result(), "FAIL")

    def test_one_node_alone_removed_copies_is_void(self):
        self.removed(b=[])
        self.assertEqual(self.result(), "VOID")

    def test_copies_of_other_actors_do_not_count(self):
        self.removed(a=[f"t/called-{i}-a" for i in range(40)], b=["t/caller-1-b"])
        self.assertEqual(self.result(), "VOID")

    def test_a_write_mode_without_a_removed_copy_is_void(self):
        self.removed(a=[f"{c}/u{i}" for c in unused.CLASSES[:2] for i in range(20)])
        self.assertEqual(self.result(), "VOID")

    def test_too_few_removed_copies_are_void(self):
        self.removed(a=[f"{c}/u{i}" for c in unused.CLASSES for i in range(9)])
        self.assertEqual(self.result(), "VOID")

    def test_a_write_nobody_acknowledged_is_void(self):
        log = self.run_ / "logs/unused.log"
        first, rest = log.read_text().split("\n", 1)
        log.write_text(rest)
        actor, op = first.split()[2:4]
        for name in FOLDERS:
            path = self.run_ / "read" / name / f"{actor}.txt"
            path.write_text("".join(x for x in path.read_text().splitlines(True) if op not in x))
        self.assertEqual(self.result(), "VOID")

    def test_a_counter_begins_again_with_each_start(self):
        self.assertEqual(unused.total([0, 3, 5, 0, 2]), 7)
        self.assertEqual(unused.removed('wasmkeep_local_reclaimed_total{reason="removed"} 9\nwasmkeep_local_reclaimed_total{reason="unused"} 4\n'), 4)


if __name__ == "__main__":
    unittest.main()
