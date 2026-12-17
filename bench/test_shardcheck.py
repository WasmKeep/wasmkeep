#!/usr/bin/env python3
"""Tests for bench/shardcheck.py, on synthetic logs and node answers, and
once end to end against a fake node over HTTP."""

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
import shardcheck  # noqa: E402


def line(t, time, key, n, **rest):
    return json.dumps({"t": t, "time": time, "key": key, "n": n,
                       "value": f"g0-{key}-{n}", **rest})


START = json.dumps({"t": "start", "time": 0.0, "key_prefix": "key-"})
# key-0: two writes acknowledged, the second after two refusals.
# key-1: one write acknowledged, a later one never acknowledged.
# key-2: sent, gave up, never acknowledged.
GOOD_LOG = [
    START,
    line("sent", 1.0, "key-0", 1), line("ack", 1.1, "key-0", 1, version=1),
    line("sent", 2.0, "key-0", 2),
    line("err", 2.1, "key-0", 2, reason="http-503"),
    line("err", 2.4, "key-0", 2, reason="connect:ConnectionRefused"),
    line("ack", 3.0, "key-0", 2, version=2),
    line("sent", 1.0, "key-1", 1), line("ack", 1.2, "key-1", 1, version=1),
    line("sent", 2.0, "key-1", 2), line("err", 2.1, "key-1", 2, reason="timeout"),
    line("sent", 1.0, "key-2", 1), line("err", 1.5, "key-2", 1, reason="gave-up"),
]
NODES = ("http://a", "http://b")


def answers(values, nodes=NODES):
    """values: {key: (status, body)}, the same through every node."""
    return {node: dict(values) for node in nodes}


GOOD_VALUES = {
    "key-0": (200, "g0-key-0-2"),
    "key-1": (200, "g0-key-1-2"),  # the unacknowledged later write landed
    "key-2": (404, "no such key\n"),
}
GOOD_LISTING = ["key-0", "key-1"]


def keys_of(log_lines):
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "run.ndjson")
        with open(path, "w", encoding="utf-8") as handle:
            handle.write("\n".join(log_lines) + "\n")
        return shardcheck.read_logs([path])


def judge(log_lines=GOOD_LOG, listings=None, values=None):
    keys, _ = keys_of(log_lines)
    listings = listings or {node: list(GOOD_LISTING) for node in NODES}
    values = values or answers(GOOD_VALUES)
    return shardcheck.judge(keys, listings, values)


class ShardCheck(unittest.TestCase):
    def test_clean_run_passes(self):
        report = judge()
        self.assertTrue(report["ok"], report["problems"])
        counts = report["counts"]
        self.assertEqual((counts["acked_keys"], counts["unacked_keys"]), (2, 1))
        self.assertEqual((counts["writes"], counts["acked"]), (5, 3))
        self.assertEqual(counts["unacked_present"], 2)
        self.assertEqual(counts["gave_up"], 1)
        self.assertEqual(report["longest_refusal"]["key"], "key-0")
        self.assertEqual(report["longest_refusal"]["seconds"], 0.9)
        self.assertEqual(report["longest_refusal"]["attempts_failed"], 2)

    def test_last_acknowledged_value_passes(self):
        values = dict(GOOD_VALUES, **{"key-1": (200, "g0-key-1-1")})
        self.assertTrue(judge(values=answers(values))["ok"])

    def test_an_older_value_than_acknowledged_fails(self):
        values = dict(GOOD_VALUES, **{"key-0": (200, "g0-key-0-1")})
        report = judge(values=answers(values))
        self.assertFalse(report["ok"])
        self.assertEqual(report["counts"]["stale"], 2)

    def test_an_acknowledged_key_absent_fails(self):
        values = dict(GOOD_VALUES, **{"key-1": (404, "no such key\n")})
        report = judge(values=answers(values))
        self.assertEqual(report["counts"]["lost"], 2)

    def test_a_value_never_sent_fails(self):
        values = dict(GOOD_VALUES, **{"key-2": (200, "g0-key-2-9")})
        self.assertEqual(judge(values=answers(values))["counts"]["foreign"], 2)

    def test_an_unreadable_acknowledged_key_fails(self):
        values = answers(GOOD_VALUES)
        values["http://b"]["key-0"] = (None, "connection refused")
        report = judge(values=values)
        self.assertEqual(report["counts"]["unreadable"], 1)

    def test_nodes_answering_differently_fail(self):
        values = answers(GOOD_VALUES)
        values["http://b"]["key-1"] = (200, "g0-key-1-1")
        report = judge(values=values)
        self.assertEqual(report["counts"]["differ"], 1)
        self.assertEqual(report["counts"]["stale"], 0)

    def test_a_doubled_key_in_a_listing_fails(self):
        listings = {"http://a": ["key-0", "key-1", "key-1"], "http://b": GOOD_LISTING}
        report = judge(listings=listings)
        self.assertEqual(report["counts"]["doubled"], 1)
        self.assertEqual(report["counts"]["listings_differ"], 0)

    def test_a_missing_or_unknown_key_in_a_listing_fails(self):
        listings = {"http://a": ["key-0", "key-9"], "http://b": GOOD_LISTING}
        counts = judge(listings=listings)["counts"]
        self.assertEqual((counts["missing"], counts["unknown"]), (1, 1))
        self.assertEqual(counts["listings_differ"], 1)

    def test_an_unacknowledged_key_may_be_listed_or_not(self):
        listings = {node: ["key-0", "key-1", "key-2"] for node in NODES}
        values = answers(dict(GOOD_VALUES, **{"key-2": (200, "g0-key-2-1")}))
        self.assertTrue(judge(listings=listings, values=values)["ok"])

    def test_a_version_reused_fails(self):
        log = list(GOOD_LOG)
        log[6] = line("ack", 3.0, "key-0", 2, version=1)
        self.assertEqual(judge(log)["counts"]["version_regressions"], 1)

    def test_a_key_of_two_generators_fails(self):
        log = GOOD_LOG + [json.dumps({"t": "sent", "time": 4.0, "key": "key-0",
                                      "n": 3, "value": "g1-key-0-3"})]
        self.assertEqual(judge(log)["counts"]["two_generators"], 1)

    def test_two_shards_answering_one_key_under_one_map_fail(self):
        log = list(GOOD_LOG)
        log[2] = line("ack", 1.1, "key-0", 1, version=1, shard="users.0", map=3)
        log[6] = line("ack", 3.0, "key-0", 2, version=2, shard="users.1", map=3)
        keys, _ = keys_of(log)
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "run.ndjson")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write("\n".join(log) + "\n")
                # A read through yet another shard, under the same map.
                handle.write(json.dumps({"t": "read", "time": 3.5, "key": "key-0",
                                         "status": "200", "shard": "users.2",
                                         "map": 3}) + "\n")
            shards = shardcheck.read_shard_answers([path])
        self.assertEqual([a[2] for a in shards["key-0"]], ["users.0", "users.1", "users.2"])
        report = shardcheck.judge(keys, {n: list(GOOD_LISTING) for n in NODES},
                                  answers(GOOD_VALUES), shards)
        self.assertFalse(report["ok"])
        self.assertTrue(report["two_shards_checked"])
        self.assertEqual(report["counts"]["two_shards"], 1)
        self.assertEqual(report["counts"]["shard_answers"], 3)

    def test_a_key_moving_between_map_versions_passes(self):
        log = list(GOOD_LOG)
        log[2] = line("ack", 1.1, "key-0", 1, version=1, shard="users.0", map=3)
        log[6] = line("ack", 3.0, "key-0", 2, version=2, shard="users.1", map=4)
        keys, _ = keys_of(log)
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "run.ndjson")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write("\n".join(log) + "\n")
            shards = shardcheck.read_shard_answers([path])
        report = shardcheck.judge(keys, {n: list(GOOD_LISTING) for n in NODES},
                                  answers(GOOD_VALUES), shards)
        self.assertTrue(report["ok"], report["problems"])
        self.assertTrue(report["two_shards_checked"])

    def test_without_shard_fields_the_check_says_it_did_not_run(self):
        report = judge()
        self.assertTrue(report["ok"])
        self.assertFalse(report["two_shards_checked"])
        self.assertEqual(report["counts"]["shard_answers"], 0)
        keys, _ = keys_of(GOOD_LOG)
        report = shardcheck.judge(keys, {n: list(GOOD_LISTING) for n in NODES},
                                  answers(GOOD_VALUES), {}, require_shards=True)
        self.assertFalse(report["ok"])
        self.assertEqual(report["counts"]["shards_not_checked"], 1)

    def test_an_old_owner_answering_after_the_move_fails(self):
        keys, _ = keys_of(GOOD_LOG)
        shards = {"key-0": [(1.0, 3, "users.0"), (2.0, 4, "users.1"), (3.0, 3, "users.0")]}
        report = shardcheck.judge(keys, {n: list(GOOD_LISTING) for n in NODES},
                                  answers(GOOD_VALUES), shards)
        self.assertFalse(report["ok"])
        self.assertEqual(report["counts"]["shard_regressions"], 1)
        self.assertEqual(report["counts"]["two_shards"], 0)
        # Moving forward only, a shard per version: passes.
        shards = {"key-0": [(1.0, 3, "users.0"), (2.0, 4, "users.1"), (3.0, 4, "users.1")]}
        report = shardcheck.judge(keys, {n: list(GOOD_LISTING) for n in NODES},
                                  answers(GOOD_VALUES), shards, require_shards=True)
        self.assertTrue(report["ok"], report["problems"])

    def test_new_fields_and_read_lines_are_read(self):
        log = GOOD_LOG + [
            json.dumps({"t": "read", "time": 4.0, "key": "key-9", "status": "404",
                        "ms": 3.2, "target": "http://a"}),
            json.dumps({"t": "scrape", "time": 4.1, "at": "end", "url": "http://a/metrics",
                        "file": "x.prom"}),
        ]
        log[6] = line("ack", 3.0, "key-0", 2, version=2, ms=2000.0, late=True)
        keys, _ = keys_of(log)
        self.assertNotIn("key-9", keys)
        self.assertTrue(judge(log)["ok"])

    def test_an_ack_never_sent_is_refused(self):
        with self.assertRaises(shardcheck.Bad):
            keys_of([START, line("ack", 1.0, "key-0", 1, version=1)])


class FakeNode(http.server.BaseHTTPRequestHandler):
    """The app's data API over a dict, listing pages of two keys."""

    store = {}
    page = 2

    def do_GET(self):  # noqa: N802
        url = urllib.parse.urlsplit(self.path)
        parts = url.path.split("/")  # '', actor, app, ACTOR, kv[, KEY]
        if len(parts) == 6 and parts[4] == "kv":
            key = urllib.parse.unquote(parts[5])
            if key in self.store:
                self.reply(200, self.store[key])
            else:
                self.reply(404, "no such key\n")
            return
        query = urllib.parse.parse_qs(url.query)
        prefix = query.get("prefix", [""])[0]
        after = query.get("after", [""])[0]
        keys = sorted(k for k in self.store if k.startswith(prefix) and k > after)
        self.reply(200, "".join(k + "\n" for k in keys[: self.page]))

    def reply(self, status, body):
        data = body.encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


class EndToEnd(unittest.TestCase):
    def test_main_lists_every_page_and_reads_every_key(self):
        FakeNode.store = {"key-0": "g0-key-0-2", "key-1": "g0-key-1-2"}
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeNode)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            FakeNode.page = 1  # forces the `after` pagination
            with tempfile.TemporaryDirectory() as tmp:
                log = os.path.join(tmp, "run.ndjson")
                with open(log, "w", encoding="utf-8") as handle:
                    handle.write("\n".join(GOOD_LOG) + "\n")
                report = os.path.join(tmp, "report.json")
                target = f"http://127.0.0.1:{server.server_address[1]}"
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    status = shardcheck.main(
                        ["--log", log, "--target", target, "--json", report,
                         "--page", "1"]
                    )
                self.assertEqual(status, 0, out.getvalue())
                with open(report, encoding="utf-8") as handle:
                    self.assertTrue(json.load(handle)["ok"])
                FakeNode.store = {"key-0": "g0-key-0-1", "key-1": "g0-key-1-2"}
                with contextlib.redirect_stdout(io.StringIO()):
                    status = shardcheck.main(["--log", log, "--target", target,
                                              "--page", "1"])
                self.assertEqual(status, 1)
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
