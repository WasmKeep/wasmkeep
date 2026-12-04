#!/usr/bin/env python3
"""Tests for bench/channels_check.py, on synthetic generator files."""

import contextlib
import copy
import io
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import channels_check  # noqa: E402

PHASES = [{"name": "join", "secs": 5}, {"name": "hold", "secs": 10}, {"name": "restart", "secs": None},
          {"name": "post", "secs": 10}, {"name": "slow", "secs": 30}, {"name": "revoke", "secs": 10}]


def latency(p99):
    return {"count": 10, "p50_ms": 20, "p99_ms": p99, "max_ms": p99}


def good():
    return [
        {"t": "start", "phases": PHASES, "revoke": 1},
        {"t": "window", "phase": "slow", "group": "chb", "slow": False, "latency": latency(30)},
        {"t": "window", "phase": "slow", "group": "cha", "slow": True, "latency": {"count": 0}},
        {"t": "publish", "phase": "hold", "room": "cha-0", "ok": 20, "unacknowledged": 0},
        {"t": "publish", "phase": "restart", "room": "cha-0", "ok": 20, "unacknowledged": 2},
        {"t": "complete", "phase": "hold", "incomplete": [], "unknown_heads": []},
        {"t": "complete", "phase": "restart", "incomplete": [{"user": "a-0", "room": "cha-0"}], "unknown_heads": []},
        {"t": "complete", "phase": "slow", "incomplete": [{"user": "a-1", "room": "cha-0", "slow": True}], "unknown_heads": []},
        {"t": "revoke", "user": "a-0", "room": "cha-0", "other": "chb-0", "status": 200, "closed": 1,
         "terminal": {"code": 4403, "reason": "revoked", "ms": 3}, "terminal_frames": 1, "socket_closed": False,
         "other_message_ms": 400, "other_after": {"gaps": 0, "repeats": 0}},
        {"t": "channel", "user": "a-0", "room": "cha-0", "gaps": 0, "repeats": 0, "misrouted": 0},
        {"t": "channel", "user": "a-0", "room": "chb-0", "gaps": 0, "repeats": 0, "misrouted": 0},
        {"t": "end", "protocol_not_selected": 0, "generator": {"valid": True}},
    ]


def run(files, *flags):
    """files: [lines]. Returns (exit status, output)."""
    with tempfile.TemporaryDirectory() as tmp:
        paths = []
        for i, lines in enumerate(files):
            path = os.path.join(tmp, f"g{i}.ndjson")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write("".join(json.dumps(line) + "\n" for line in lines))
            paths.append(path)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            status = channels_check.main([*flags, *paths])
        return status, out.getvalue()


def edit(lines, t, fn, index=0):
    lines = copy.deepcopy(lines)
    fn([line for line in lines if line["t"] == t][index])
    return lines


class ChannelsCheck(unittest.TestCase):
    def test_clean_run_passes(self):
        status, out = run([good(), good()])
        self.assertEqual(status, 0, out)
        self.assertIn("losses: ok", out)
        self.assertIn("slow: ok", out)
        self.assertIn("revoke: ok", out)
        # The signal phase (a restart) is not a loss phase by default.
        status, out = run([good()], "--loss-phases", "hold,restart")
        self.assertEqual(status, 1)
        self.assertIn("unacknowledged 2 in restart", out)

    def test_a_gap_a_repeat_or_another_rooms_message_misses(self):
        for key in ("gaps", "repeats", "misrouted"):
            status, out = run([good(), edit(good(), "channel", lambda c, k=key: c.update({k: 1}), 1)])
            self.assertEqual(status, 1, key)
            self.assertIn(f"chb-0 {key} 1", out)

    def test_incomplete_and_unfinished_runs_miss(self):
        status, out = run([edit(good(), "complete", lambda c: c["incomplete"].append({"user": "a-3", "room": "chb-0"}))])
        self.assertEqual(status, 1)
        self.assertIn("1 channels incomplete after hold", out)
        status, out = run([[line for line in good() if line["t"] != "end"]])
        self.assertEqual(status, 1)
        self.assertIn("no end line", out)
        status, out = run([edit(good(), "end", lambda e: e.update({"protocol_not_selected": 2}))])
        self.assertEqual(status, 1)

    def test_slow_p99_per_generator(self):
        status, out = run([good(), edit(good(), "window", lambda w: w.update({"latency": latency(1500)}))])
        self.assertEqual(status, 1)
        self.assertIn("chb p99 1500 ms > 1000 ms", out)
        status, out = run([[line for line in good() if line["t"] != "window"]])
        self.assertEqual(status, 1)
        self.assertIn("no chb latency in slow", out)
        status, _ = run([good()], "--p99-ms", "20")
        self.assertEqual(status, 1)

    def test_revoke_needs_one_terminal_frame_the_socket_and_the_other_channel(self):
        for change, why in [
            (lambda r: r.update({"terminal": None}), "no terminal frame 4403"),
            (lambda r: r.update({"terminal_frames": 2}), "2 terminal frames"),
            (lambda r: r.update({"socket_closed": True}), "the socket closed"),
            (lambda r: r.update({"other_message_ms": 6000}), "next message after 6000 ms"),
            (lambda r: r.update({"other_message_ms": None}), "next message after None ms"),
            (lambda r: r.update({"other_after": {"gaps": 1, "repeats": 0}}), "gaps 1"),
            (lambda r: r.update({"status": 503, "closed": None}), "answered 503"),
        ]:
            status, out = run([edit(good(), "revoke", change)])
            self.assertEqual(status, 1, why)
            self.assertIn(why, out)
        status, out = run([good()], "--revokes", "20")
        self.assertEqual(status, 1)
        self.assertIn("1 revokes, 20 wanted", out)

    def test_phases_absent_are_skipped(self):
        lines = [line for line in good() if line["t"] not in ("revoke", "window")]
        lines[0] = {"t": "start", "phases": PHASES[:4], "revoke": 1}
        status, out = run([lines])
        self.assertEqual(status, 0, out)
        self.assertIn("slow: skipped", out)
        self.assertIn("revoke: skipped", out)

    def test_a_saturated_generator_is_reported(self):
        status, out = run([edit(good(), "end", lambda e: e.update({"generator": {"valid": False}}))])
        self.assertEqual(status, 1)
        self.assertIn("saturated", out)


if __name__ == "__main__":
    unittest.main()
