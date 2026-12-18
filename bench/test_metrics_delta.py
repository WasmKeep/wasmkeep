#!/usr/bin/env python3
"""Tests for bench/metrics_delta.py, on synthetic metrics pages."""

import contextlib
import gzip
import io
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import metrics_delta  # noqa: E402

BEFORE = """\
# HELP wasmkeep_durable_write_seconds A direct durable write.
# TYPE wasmkeep_durable_write_seconds histogram
wasmkeep_durable_write_seconds_bucket{le="0.1"} 10
wasmkeep_durable_write_seconds_bucket{le="0.5"} 18
wasmkeep_durable_write_seconds_bucket{le="1"} 20
wasmkeep_durable_write_seconds_bucket{le="+Inf"} 20
wasmkeep_durable_write_seconds_sum 3.0
wasmkeep_durable_write_seconds_count 20
wasmkeep_events_total{app="a",class="kv",kind="request",outcome="ok"} 100
wasmkeep_events_total{app="a",class="kv",kind="request",outcome="trap"} 1
wasmkeep_mailbox_wait_seconds_bucket{class="kv",le="0.01"} 50
wasmkeep_mailbox_wait_seconds_bucket{class="kv",le="+Inf"} 50
wasmkeep_mailbox_wait_seconds_sum{class="kv"} 0.1
wasmkeep_mailbox_wait_seconds_count{class="kv"} 50
wasmkeep_other_total 7
"""
AFTER = """\
wasmkeep_durable_write_seconds_bucket{le="0.1"} 10
wasmkeep_durable_write_seconds_bucket{le="0.5"} 108
wasmkeep_durable_write_seconds_bucket{le="1"} 119
wasmkeep_durable_write_seconds_bucket{le="+Inf"} 120
wasmkeep_durable_write_seconds_sum 43.0
wasmkeep_durable_write_seconds_count 120
wasmkeep_events_total{app="a",class="kv",kind="request",outcome="ok"} 400
wasmkeep_events_total{app="a",class="kv",kind="request",outcome="trap"} 1
wasmkeep_events_total{app="a",class="app",kind="request",outcome="ok"} 5
wasmkeep_mailbox_wait_seconds_bucket{class="kv",le="0.01"} 40
wasmkeep_mailbox_wait_seconds_bucket{class="kv",le="+Inf"} 45
wasmkeep_mailbox_wait_seconds_sum{class="kv"} 0.2
wasmkeep_mailbox_wait_seconds_count{class="kv"} 45
wasmkeep_other_total 9
"""


class Delta(unittest.TestCase):
    def setUp(self):
        self.report = metrics_delta.delta(metrics_delta.parse(BEFORE),
                                          metrics_delta.parse(AFTER))

    def test_a_histogram_counts_only_the_step(self):
        writes = self.report["wasmkeep_durable_write_seconds"][""]
        self.assertEqual(writes["count"], 100)
        self.assertEqual(writes["sum"], 40.0)
        self.assertEqual(writes["mean"], 0.4)
        # 0 in the step at or under 0.1, 90 under 0.5, 99 under 1, 100 in all.
        self.assertEqual(writes["p50"], 0.5)
        self.assertEqual(writes["p90"], 0.5)
        self.assertEqual(writes["p99"], 1.0)
        self.assertNotIn("reset", writes)

    def test_counters_by_labels(self):
        events = self.report["wasmkeep_events_total"]
        self.assertEqual(
            events['app="a",class="kv",kind="request",outcome="ok"']["delta"], 300)
        self.assertEqual(
            events['app="a",class="kv",kind="request",outcome="trap"']["delta"], 0)
        # A series that appeared during the step counts from zero.
        self.assertEqual(
            events['app="a",class="app",kind="request",outcome="ok"']["delta"], 5)

    def test_a_series_that_went_down_is_a_reset(self):
        wait = self.report["wasmkeep_mailbox_wait_seconds"]['class="kv"']
        self.assertTrue(wait["reset"])
        self.assertEqual(wait["count"], 45)

    def test_other_families_are_left_out_unless_named(self):
        self.assertNotIn("wasmkeep_other_total", self.report)
        only = metrics_delta.delta(metrics_delta.parse(BEFORE), metrics_delta.parse(AFTER),
                                   ("wasmkeep_other_total",))
        self.assertEqual(list(only), ["wasmkeep_other_total"])
        self.assertEqual(only["wasmkeep_other_total"][""]["delta"], 2)

    def test_a_quantile_beyond_the_last_bound(self):
        self.assertEqual(metrics_delta.quantile([(1.0, 1), (float("inf"), 10)], 10, 0.99),
                         "+Inf")
        self.assertIsNone(metrics_delta.quantile([(1.0, 0)], 0, 0.5))


class Main(unittest.TestCase):
    def test_pairs_from_a_generator_log_and_gzip(self):
        with tempfile.TemporaryDirectory() as tmp:
            before = os.path.join(tmp, "run.ndjson.start-0.prom")
            after = os.path.join(tmp, "run.ndjson.end-0.prom.gz")
            with open(before, "w", encoding="utf-8") as handle:
                handle.write(BEFORE)
            with gzip.open(after, "wt", encoding="utf-8") as handle:
                handle.write(AFTER)
            log = os.path.join(tmp, "run.ndjson")
            with open(log, "w", encoding="utf-8") as handle:
                for at, path in (("start", before), ("end", after)):
                    handle.write(json.dumps({"t": "scrape", "time": 1.0, "at": at,
                                             "url": "http://n1:9200/metrics",
                                             "file": path}) + "\n")
                handle.write(json.dumps({"t": "scrape", "time": 2.0, "at": "end",
                                         "url": "http://n2:9200/metrics",
                                         "reason": "timeout"}) + "\n")
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(metrics_delta.main(["--log", log]), 0)
            lines = out.getvalue().strip().splitlines()
            self.assertEqual(len(lines), 1)
            report = json.loads(lines[0])
            self.assertEqual(report["url"], "http://n1:9200/metrics")
            self.assertEqual(
                report["families"]["wasmkeep_durable_write_seconds"][""]["count"], 100)

    def test_a_missing_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            missing = os.path.join(tmp, "missing.prom")
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(metrics_delta.main([missing, missing]), 2)


if __name__ == "__main__":
    unittest.main()
