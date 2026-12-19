#!/usr/bin/env python3
"""Tests for bench/aggcheck.py, on synthetic logs and root answers, and once
end to end against a fake front over HTTP."""

import contextlib
import http.server
import io
import json
import os
import sys
import tempfile
import threading
import unittest
import urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import aggcheck  # noqa: E402


def add(page, outcome, t="add"):
    return json.dumps({"t": t, "time": 1.0, "page": page, "outcome": outcome,
                       "status": "204", "ms": 3.0, "target": "http://a"})


RUN = [
    json.dumps({"t": "start", "time": 0.0, "gen": "g0"}),
    add("p0", "ack"), add("p0", "ack"), add("p1", "ack"),
    add("p1", "unknown"),            # may or may not have counted
    add("p2", "refused"),            # not counted
    add("p2", "unsent"),             # not counted
    add("paid", "ack", t="paid"), add("paid", "unknown", t="paid"),
    json.dumps({"t": "skip", "time": 2.0, "kind": "add"}),
    json.dumps({"t": "end", "time": 3.0}),
]
PROBE = [
    json.dumps({"t": "start", "time": 0.0, "probe": True, "page": "probe"}),
    json.dumps({"t": "base", "time": 0.1, "views": 0}),
    json.dumps({"t": "visible", "time": 1.0, "n": 1, "ack_ms": 3.0, "visible_s": 2.5}),
    json.dumps({"t": "visible", "time": 2.0, "n": 2, "ack_ms": 3.0, "visible_s": 3.5}),
    json.dumps({"t": "end", "time": 3.0, "acked": 2}),
]
# What a good root shows: total = 3 acked + 2 probe adds (+ the unknown one, here counted).
GOOD = {"total": 6, "paid": 1, "page:p0": 2, "page:p1": 2, "page:probe": 2}


def logs(*contents):
    paths = []
    for lines in contents:
        handle = tempfile.NamedTemporaryFile("w", suffix=".ndjson", delete=False, encoding="utf-8")
        handle.write("\n".join(lines) + "\n")
        handle.close()
        paths.append(handle.name)
    return paths


class Judge(unittest.TestCase):
    def setUp(self):
        self.paths = logs(RUN, PROBE)
        self.series, self.probes = aggcheck.read_logs(self.paths)

    def tearDown(self):
        for p in self.paths:
            os.unlink(p)

    def judge(self, counts, stats=None, lossy=False, visible=None):
        return aggcheck.judge(self.series, counts, stats or {"gaps": 0}, self.probes, lossy, visible)

    def test_reads_the_logs(self):
        self.assertEqual(self.series["total"], {"ack": 5, "unknown": 1})
        self.assertEqual(self.series["page:p1"], {"ack": 1, "unknown": 1})
        self.assertEqual(self.series["page:p2"], {"ack": 0, "unknown": 0})
        self.assertEqual(self.series["paid"], {"ack": 1, "unknown": 1})
        self.assertEqual(self.series["page:probe"], {"ack": 2, "unknown": 0})

    def test_each_probe_log_credits_its_own_page(self):
        rehearsal = [
            json.dumps({"t": "start", "probe": True, "page": "rehearsal"}),
            json.dumps({"t": "visible", "n": 1, "visible_s": 1.0}),
            json.dumps({"t": "probe-sent", "n": 2}),  # unresolved in this log
        ]
        self.paths[1:1] = logs(rehearsal)
        series, probes = aggcheck.read_logs(self.paths)
        counts = dict(GOOD, total=7, **{"page:rehearsal": 1})
        report = aggcheck.judge(series, counts, {"gaps": 0}, probes, False, None)
        self.assertTrue(report["ok"], report["problems"])
        self.assertEqual(series["page:rehearsal"], {"ack": 1, "unknown": 1})
        self.assertEqual(series["page:probe"], {"ack": 2, "unknown": 0})

    def test_a_good_root_passes(self):
        report = self.judge(GOOD)
        self.assertTrue(report["ok"], report["problems"])
        self.assertEqual(report["visible"]["p99_s"], 3.5)
        # The unknown add may also not have counted.
        report = self.judge(dict(GOOD, total=5, **{"page:p1": 1}))
        self.assertTrue(report["ok"], report["problems"])

    def test_above_fails(self):
        report = self.judge(dict(GOOD, **{"page:p0": 3}))
        self.assertFalse(report["ok"])
        self.assertTrue(report["problems"][0].startswith("above: page:p0"))
        report = self.judge(dict(GOOD, **{"page:p2": 1}))
        self.assertIn("above: page:p2 1 > acknowledged 0 + unknown 0", report["problems"])

    def test_short_fails_unless_lossy(self):
        counts = dict(GOOD, total=4, **{"page:p0": 1})
        self.assertFalse(self.judge(counts)["ok"])
        report = self.judge(counts, lossy=True)
        self.assertTrue(report["ok"], report["problems"])
        self.assertEqual(report["short"], {"total": 1, "page:p0": 1})

    def test_a_durable_add_is_never_lost(self):
        report = self.judge(dict(GOOD, paid=0), lossy=True)
        self.assertIn("durable_lost: paid 0 < acknowledged 1", report["problems"])

    def test_gaps_and_visibility(self):
        self.assertIn("gaps: the root's gaps is 2", self.judge(GOOD, {"gaps": 2})["problems"])
        self.assertIn("visible_late: probe p99 3.5 s > 3.0 s (0 acknowledged adds never seen)",
                      self.judge(GOOD, visible=3.0)["problems"])
        self.assertTrue(self.judge(GOOD, visible=6.0)["ok"])

    def test_a_probe_add_never_seen_and_one_cut_short(self):
        probe = PROBE[:-1] + [
            json.dumps({"t": "probe-sent", "time": 2.4, "n": 3}),
            json.dumps({"t": "not-visible", "time": 2.4, "n": 3, "ack_ms": 3.0}),
            json.dumps({"t": "probe-sent", "time": 2.6, "n": 4}),  # stopped here
        ]
        paths = logs(RUN, probe)
        try:
            series, probes = aggcheck.read_logs(paths)
        finally:
            for p in paths:
                os.unlink(p)
        self.assertEqual(probes["unresolved"], 1)
        # The add the probe was stopped in may count: unknown.
        self.assertEqual(series["page:probe"], {"ack": 3, "unknown": 1})
        counts = dict(GOOD, total=8, **{"page:probe": 4})
        report = aggcheck.judge(series, counts, {"gaps": 0}, probes, False, None)
        self.assertTrue(report["ok"], report["problems"])
        self.assertTrue(report["visible"]["p99_never_seen"])
        self.assertIsNone(report["visible"]["p99_s"])
        report = aggcheck.judge(series, counts, {"gaps": 0}, probes, False, 10.0)
        self.assertIn("visible_late: probe p99 inf s > 10.0 s (1 acknowledged adds never seen)",
                      report["problems"])

    def test_a_series_no_log_names_fails_and_is_listed(self):
        # A probe of another run, on a page of its own, adding to this app.
        report = self.judge(dict(GOOD, total=8, **{"page:probe-t1": 2}))
        self.assertFalse(report["ok"])
        self.assertEqual(report["unlogged"], ["page:probe-t1"])
        self.assertIn("above: page:probe-t1 2 > acknowledged 0 + unknown 0", report["problems"])
        self.assertEqual(self.judge(GOOD)["unlogged"], [])

    def test_probe_adds_under_a_middle(self):
        probe = PROBE[:2] + [
            json.dumps({"t": "visible", "time": 1.0, "n": 1, "leaf": 70, "ack_ms": 3.0,
                        "visible_s": 4.0}),
            json.dumps({"t": "visible", "time": 2.0, "n": 2, "leaf": 3, "ack_ms": 3.0,
                        "visible_s": 1.0}),
        ]
        paths = logs(RUN, probe)
        try:
            series, probes = aggcheck.read_logs(paths)
        finally:
            for p in paths:
                os.unlink(p)
        report = aggcheck.judge(series, GOOD, {"gaps": 0}, probes, False, None)
        self.assertEqual(report["visible"]["under_middle_n"], 1)
        self.assertEqual(report["visible"]["under_middle_p99_s"], 4.0)
        self.assertEqual(report["visible"]["n"], 2)


class FakeFront(http.server.BaseHTTPRequestHandler):
    counts = GOOD

    def log_message(self, *args):
        pass

    def do_GET(self):  # noqa: N802
        url = urllib.parse.urlparse(self.path)
        if url.path == "/stats":
            body = {"gaps": 0, "children": 1}
        elif url.path == "/counts":
            pages = sorted((k[5:], v) for k, v in self.counts.items() if k.startswith("page:"))
            after = urllib.parse.parse_qs(url.query).get("after", [None])[0]
            if after:
                pages = [p for p in pages if p[0] > after]
            # Two pages per answer, to exercise `after`.
            body = {"total": self.counts["total"], "paid": self.counts["paid"], "more": len(pages) > 2,
                    "pages": [{"page": p, "views": v} for p, v in pages[:2]]}
        else:
            self.send_response(404)
            self.end_headers()
            return
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class EndToEnd(unittest.TestCase):
    def test_against_a_fake_front(self):
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeFront)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        paths = logs(RUN, PROBE)
        report_path = paths[0] + ".json"
        try:
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                code = aggcheck.main([f"--log={p}" for p in paths] + [
                    "--target", f"http://127.0.0.1:{server.server_port}", "--wait", "0",
                    "--visible-p99", "6", "--json", report_path])
            self.assertEqual(code, 0, out.getvalue())
            with open(report_path, encoding="utf-8") as handle:
                report = json.load(handle)
            self.assertEqual(report["counts"]["series"], 6)
            self.assertEqual(report["counts"]["total_root"], 6)
            self.assertLess(report["settled_s"], 1.0)
            self.assertEqual(report["reads"], 1)
        finally:
            server.shutdown()
            for p in paths + [report_path]:
                if os.path.exists(p):
                    os.unlink(p)

    def test_settle_reads_again_until_the_root_caught_up(self):
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeFront)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        paths = logs(RUN, PROBE)
        behind = dict(GOOD, total=2, **{"page:p0": 0})
        FakeFront.counts = behind
        # The root catches up after the first read.
        timer = threading.Timer(0.3, lambda: setattr(FakeFront, "counts", GOOD))
        timer.start()
        report_path = paths[0] + ".json"
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                code = aggcheck.main([f"--log={p}" for p in paths] + [
                    "--target", f"http://127.0.0.1:{server.server_port}", "--wait", "0",
                    "--settle", "5", "--every", "0.2", "--json", report_path])
            self.assertEqual(code, 0)
            with open(report_path, encoding="utf-8") as handle:
                report = json.load(handle)
            self.assertGreaterEqual(report["reads"], 2)
            self.assertGreater(report["settled_s"], 0.0)
            # Never caught up: fails once --settle has passed.
            FakeFront.counts = behind
            with contextlib.redirect_stdout(io.StringIO()):
                code = aggcheck.main([f"--log={p}" for p in paths] + [
                    "--target", f"http://127.0.0.1:{server.server_port}", "--wait", "0",
                    "--settle", "0.5", "--every", "0.2", "--json", report_path])
            self.assertEqual(code, 1)
            with open(report_path, encoding="utf-8") as handle:
                self.assertIsNone(json.load(handle)["settled_s"])
        finally:
            timer.cancel()
            server.shutdown()
            server.server_close()
            for p in paths + [report_path]:
                if os.path.exists(p):
                    os.unlink(p)
            FakeFront.counts = GOOD
            server.shutdown()
            for p in paths + [report_path]:
                if os.path.exists(p):
                    os.unlink(p)


if __name__ == "__main__":
    unittest.main()
