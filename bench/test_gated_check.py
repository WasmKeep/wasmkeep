#!/usr/bin/env python3
"""Small records in gated.py's on-disk format. Break one promise at a time."""

import contextlib
import io
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent / "kill"))
import gated_check
from gated import ACTORS, HOT, SINGLE


class Controls(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.run = pathlib.Path(folder.name)
        app = dict(floor="0.31", heads=True, gated=["ledger"], versions=dict.fromkeys("abc", "0.31.0"))
        self.data = dict(seconds=240, kills=3, begun=10, ended=250, initial=app, final=app, verify=0,
                         starts=[[n, "started 1", 1] for n in "abc"], stops=["stop 1, exit 0"] * 3,
                         baseline=[dict(node=n, uploads=1) for n in "abc"],
                         last=[dict(node=n, uploads=9) for n in "abc"], rounds=[], reads={})
        histories = {a: [] for a in ACTORS}
        requests = {a: [] for a in ACTORS}
        heard = []

        def write(actor, at, lane, node, phase, result=None, keep=True):
            op = f"{actor}-{lane}-{at}"
            seq = len(histories[actor]) + 1
            requests[actor].extend([f"sent {at} {op} {node} {phase}\n",
                                    f"done {at + 1} {op} {node} {result or seq}\n"])
            if keep:
                histories[actor].append(op)
            return f"{seq}:{op}"

        def read(phase, at, via=None):
            self.data["reads"][phase] = dict(at=at, via=via, done=dict.fromkeys(ACTORS, at + 1))
            folder = self.run / phase / "ledger"
            folder.mkdir(parents=True)
            for actor, ids in histories.items():
                (folder / f"{actor}.txt").write_text("".join(f"{i} {op}\n" for i, op in enumerate(ids, 1)))

        for a in HOT + list(SINGLE):
            for lane in range(32 if a in HOT else 1):
                write(a, 12, lane, "a", "load")
        # Both legal outcomes, with no observation elsewhere.
        write("s3", 14, 0, "a", "load", "http-503")
        write("s3", 16, 0, "a", "load", "IncompleteReadError", keep=False)
        for a, way in SINGLE.items():
            if way:
                pair = write(a, 20, 0, "a", "load", "http-503")
                if way == "call":
                    histories["receipts"].append(pair)
                else:
                    heard.append(f"{way} 20.5 {a} {pair}\n")
        (self.run / "heard.log").write_text("".join(heard))
        for i, n in enumerate("abc"):
            at, via = 70 + 60 * i, "bca"[i]
            self.data["rounds"].append(dict(node=n, held=3, before=at - 0.1, at=at, kill=at, dead=at + 0.1,
                                            ready=at + 45, exit="kill 1, exit -9", uploads=5))
            self.data["starts"].append([n, "started 1", at + 45])
            read(f"kill{i}", at + 3, via)
            for a in ACTORS:
                write(a, at + 6, "probe", via, f"kill{i}")
        read("bucket1", 251)
        for i, n in enumerate("abc"):
            read(n, 253 + 2*i, n)
        for i, n in enumerate("abc"):
            for a in ACTORS:
                write(a, 260 + 2*i, "last", n, "last" + n)
        read("bucket2", 270)
        for a, lines in requests.items():
            lines.sort(key=lambda line: float(line.split()[1]))
            (self.run / f"{a}.log").write_text("".join(lines))

    def expect(self, code=0, reason="PASS"):
        (self.run / "trial.json").write_text(json.dumps(self.data))
        with contextlib.redirect_stdout(io.StringIO()) as out:
            actual = gated_check.report(self.run)
        self.assertEqual(actual, code, out.getvalue())
        self.assertEqual(out.getvalue().splitlines()[-1], {0: "", 1: "FAIL ", 3: "VOID "}[code] + reason)

    def test_the_floor_is_the_mode_s_first_version_or_later(self):
        for floor, good in (("0.30", False), ("0.4", False), ("0.31", True), ("0.32", True), ("1.0", True)):
            self.assertIs(gated_check.at_least(floor), good, floor)

    def test_green(self):
        self.expect()

    def test_http(self):
        path = self.run / "bucket2/ledger/h0.txt"
        path.write_text("".join(path.read_text().splitlines(True)[:-1]))
        self.expect(1, "HTTP missing or renumbered")

    def lose(self, actor, channel):
        # The HTTP client got a 503 for number two. At the first recovery
        # only the independent observer can require that row.
        path = self.run / f"kill0/ledger/{actor}.txt"
        path.write_text(path.read_text().splitlines(True)[0])
        self.expect(1, channel + " missing or renumbered")

    def test_socket(self):
        self.lose("s0", "socket")

    def test_call(self):
        self.lose("s1", "call")

    def test_fetch(self):
        self.lose("s2", "fetch")

    def test_duplicate_unknown(self):
        path = self.run / "bucket2/ledger/s3.txt"
        lines = path.read_text().splitlines()
        with path.open("a") as out:
            out.write(f"{len(lines)+1} {lines[1].split()[1]}\n")
        self.expect(1, "duplicate id")

    def test_wrong_socket_number(self):
        path = self.run / "heard.log"
        path.write_text(path.read_text().replace("2:s0-", "3:s0-"))
        self.expect(1, "socket missing or renumbered")

    def test_gap(self):
        path = self.run / "bucket2/ledger/s3.txt"
        path.write_text(path.read_text().replace("2 s3-", "3 s3-"))
        self.expect(1, "sequence")

    def test_void(self):
        for r in self.data["rounds"]:
            r["held"] = 0
        self.expect(3, "answers held on the victim")

    def test_stale_samples(self):
        for r in self.data["rounds"][:2]:
            r["before"] -= 10
        self.expect(3, "answers held on the victim")

    def test_loss_beats_void(self):
        for r in self.data["rounds"]:
            r["held"] = 0
        self.test_http()

    def test_never_ended(self):
        with (self.run / "h0.log").open("a") as log:
            log.write("sent 30 h0-0-30 a load\n")
        self.expect(1, "request deadline")

    def test_late_error(self):
        with (self.run / "h0.log").open("a") as log:
            log.write("sent 30 h0-0-30 a load\ndone 151 h0-0-30 a http-503\n")
        self.expect(1, "request deadline")


if __name__ == "__main__":
    unittest.main()
