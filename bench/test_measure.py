"""Synthetic runs only. Keep every CSV in memory."""
from contextlib import redirect_stderr
import csv
import io
import re
import sqlite3
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import measure_load
from measure import collect, release
from measure_nodes import placed
from measure_load import audit, cold, deliveries, drive, first_write
from measure_table import FIELDS, SETTINGS, parse, schedule, table

PINS = {p: "1.0.0" for p in ("wasmkeep", "workerd", "celld", "rivet")}


def fake(workload="room", failure=None, speed=300):
    counts = {}
    def run(mode, case, refused):
        n = counts[mode] = counts.get(mode, 0) + 1
        if failure and mode == "celld-bucket" and n == 3:
            raise failure
        ns = [5, 2, 1, 4, 3][(n - 1) % 5] * 1_000_000
        if case in ("hot", "many", "wake"):
            refused.append("a0")
            return dict(rps=100 if mode == "celld-bucket" and case == "hot" else 50,
                        p50_ns=ns, p99_ns=2 * ns)
        return dict(ns=ns)
    stream = io.StringIO()
    with redirect_stderr(io.StringIO()), patch("measure.measure_load.capacity", return_value=speed):
        failed = collect(stream, workload, PINS, "a" * 40, "dedicated-disk", run)
    if failed != (bool(failure) or speed < 300):
        raise AssertionError("wrong exit status")
    stream.seek(0)
    return stream


def encode(rows):
    out = io.StringIO()
    writer = csv.DictWriter(out, FIELDS)
    writer.writeheader()
    writer.writerows(rows)
    out.seek(0)
    return out


class Evidence(unittest.TestCase):
    def test_no_evidence_from_an_untagged_or_dirty_build(self):
        for tags, status in (("", ""), ("v1.2.3", "changed")):
            with patch("measure.workspace_version", return_value="1.2.3"), patch(
                    "measure.subprocess.check_output", side_effect=["a" * 40, tags, status]):
                with self.assertRaises(SystemExit):
                    release()

    def test_tag_tracks_workspace(self):
        with patch("measure.workspace_version", return_value="1.2.3"), patch(
                "measure.subprocess.check_output", side_effect=["a" * 40, "v1.2.3", ""]):
            self.assertEqual(release(), "a" * 40)

    def test_client_limit_uses_fastest_in_same_case_and_round(self):
        rows, _ = parse(fake("counter", speed=299))
        self.assertEqual({r["status"] for r in rows if r["case"] == "hot"}, {"limited by the client"})
        self.assertEqual({r["status"] for r in rows if r["case"] == "many"}, {"ok"})
        text, failed = table([encode(rows)])
        self.assertTrue(failed)
        self.assertIn("limited by the client", text)
        self.assertNotIn("[", next(line for line in text.splitlines() if "Hot counter" in line))
        rows[0]["status"] = "ok"
        with self.assertRaises(ValueError):
            parse(encode(rows))
        rows, _ = parse(fake("counter"))
        for field, value in (("p99_ns", "1"), ("p50_ns", "nan"), ("client_rps", "1"),
                             ("rps", "101"), ("ns", "4")):
            with self.assertRaises(ValueError):
                parse(encode([dict(rows[0], **{field: value}), *rows[1:]]))

    def test_a_deliberately_unmeasured_cluster_stays_in_the_table(self):
        with patch.dict(SETTINGS, unmeasured=["rivet-bucket"]):
            text, failed = table([fake("failover")])
        self.assertFalse(failed)
        self.assertIn("not measured by us", next(l for l in text.splitlines() if "rivet-bucket" in l))

    def test_a_missing_mode_cannot_be_disguised_as_unsupported(self):
        rows, _ = parse(fake("failover"))
        rows[0].update(status="not measured by us", ns="")
        with self.assertRaises(ValueError):
            parse(encode(rows))

    def test_table_keeps_modes_and_cases_separate(self):
        text, failed = table([fake("counter"), fake(), fake("wake"), fake("failover")])
        self.assertFalse(failed)
        for case in ("Hot counter", "Many counters", "Wake", "Room", "Kill"):
            self.assertIn(case, text)
        self.assertIn("3 [1, 5]", text)
        self.assertIn("follower disk or bucket", text)
        self.assertIn("Local SQLite", text)
        self.assertIn("No acknowledged write lost", text)
        self.assertIn("Experimental cluster", text)
        self.assertIn("Requests/s", text)
        self.assertIn("p99 ms", text)

    def test_rounds_change_the_order_of_real_runs(self):
        for workload in ("failover", "room"):
            rows, _ = parse(fake(workload))
            rounds = {}
            for r in rows:
                if r["status"] == "ok":
                    rounds.setdefault(r["round"], []).append(r["mode"].split("-")[0])
            orders = list(rounds.values())
            self.assertGreaterEqual(len(orders), 5)
            for before, after in zip(orders, orders[1:]):
                self.assertCountEqual(before, after)
                self.assertNotEqual(before, after)

    def test_one_loss_invalidates_the_whole_row(self):
        data = fake("failover", ValueError("lost acknowledged write"))
        rows, _ = parse(data)
        bad = [r for r in rows if r["status"] == "lost acknowledged write"]
        self.assertEqual(len(bad), 1)
        self.assertEqual(bad[0]["ns"], "")
        text, failed = table([encode(rows)])
        self.assertTrue(failed)
        line = next(line for line in text.splitlines() if "celld-bucket" in line)
        self.assertIn("lost acknowledged write", line)
        self.assertNotIn("[", line)
        bad[0]["ns"] = "10"
        with self.assertRaises(ValueError):
            parse(encode(rows))

    def test_missing_program_is_failure_and_raw_error_stays_private(self):
        data = fake(failure=FileNotFoundError("sensitive"))
        self.assertNotIn("sensitive", data.getvalue())
        text, failed = table([data])
        self.assertTrue(failed)
        self.assertNotIn("not measured by us", text)

    def test_reject_partial_repeated_mixed_and_bad_data(self):
        rows, _ = parse(fake())
        for changed in (rows[:-1], rows[1:], rows + rows[:1], [rows[1], *rows[1:]]):
            with self.assertRaises(ValueError):
                parse(encode(changed))
        for field, value in (("ns", "NaN"), ("ns", "-1"), ("ns", "inf"), ("ns", ""),
                             ("settings", "{}"), ("position", "3"), ("round", "2"),
                             ("saved", "unknown"), ("version", "2.0.0"), ("case", "wake"),
                             ("machine", "vm-disk"), ("commit", "b" * 40)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                parse(encode([dict(rows[0], **{field: value}), *rows[1:]]))
        with self.assertRaises(ValueError):
            table([fake(), fake()])
        with self.assertRaises(ValueError):
            table([fake("wake"), encode([dict(r, machine="vm-disk") for r in rows])])
        with self.assertRaises(ValueError):
            parse(io.StringIO("bad,header\n"))
        with patch.dict(SETTINGS, rounds=4), self.assertRaises(ValueError):
            list(schedule("wake"))


class Answers(unittest.TestCase):
    def test_placement_requires_three_distinct_disks_and_a_grant(self):
        replicas = dict(disks=[dict(worker_id=[i]) for i in range(3)], members=[1, 2, 3], phase="Stable")
        part = dict(replicaSet=replicas, split=None, maintainer="owner",
                    alarmIndexInitializationPhase="NativeEmpty")
        manifest = dict(partitions=[part], stoppingWorkers=[])
        self.assertTrue(placed(manifest, 3))
        self.assertFalse(placed(dict(manifest, partitions=[]), 3))
        self.assertFalse(placed(dict(manifest, stoppingWorkers=["owner"]), 3))
        for key, value in (("maintainer", None), ("split", True)):
            self.assertFalse(placed(dict(manifest, partitions=[dict(part, **{key: value})]), 3))
        replicas["disks"][1] = replicas["disks"][0]
        self.assertFalse(placed(manifest, 3))

    def test_rivet_uses_the_same_counter_sql(self):
        def statements(path):
            text = (Path(__file__).parent / path).read_text()
            return [' '.join(sql.split()) for sql in re.findall(
                r'["`](CREATE TABLE IF NOT EXISTS ops .*?|INSERT INTO ops .*?|SELECT seq FROM ops .*?)["`]', text, re.S)]
        sql = statements("rivet/server.mjs")
        self.assertEqual(sql, statements("measure/objects.mjs"))
        with sqlite3.connect(":memory:") as db:
            db.execute(sql[0])
            for token, n in (("a", 1), ("a", 1), ("b", 2)):
                db.execute(sql[1], (token,))
                self.assertEqual(db.execute(sql[2], (token,)).fetchone(), (n,))

    def test_failed_rounds_keep_all_setup_refusals(self):
        def run(mode, case, refused):
            nodes = SimpleNamespace(start=lambda: (1, None), bin=Path("."))
            return measure_load.run(case, dict(clients=2, actors=2), nodes, refused)
        stream = io.StringIO()
        with (patch("measure_load.request", return_value=(503, "")) as sent, patch("measure_load.time.sleep"),
              patch("measure_load.capacity", return_value=1000), redirect_stderr(io.StringIO())):
            self.assertTrue(collect(stream, "wake", PINS, "a" * 40, "dedicated-disk", run))
        stream.seek(0)
        text, failed = table([stream])
        self.assertTrue(failed)
        totals = [int(line.split("|")[-3]) for line in text.splitlines() if "request failed" in line]
        self.assertEqual(sum(totals), sent.call_count)
        self.assertGreaterEqual(min(totals), 5 * SETTINGS["rounds"])

    def test_a_refused_first_write_is_sent_again_and_counted(self):
        refused = []
        answers = [(500, ""), (503, ""), (200, "1")]
        with patch("measure_load.request", side_effect=answers) as sent, patch("measure_load.time.sleep"):
            self.assertEqual(first_write(1, "a7", refused), ("a7", "a7", 1))
            self.assertEqual(len(refused), 2)
        self.assertEqual({c.args for c in sent.call_args_list}, {(1, "ledger/a7/op?id=a7", "POST")})
        with patch("measure_load.request", return_value=(500, "")), patch("measure_load.time.sleep"):
            with self.assertRaisesRegex(ValueError, "request failed"):
                first_write(1, "a7", refused)
        self.assertEqual(len(refused), 7)

    def test_the_table_says_how_many_first_writes_were_refused(self):
        text, _ = table([fake("counter"), fake()])
        lines = text.splitlines()
        self.assertTrue(all("| 5 | Passed |" in l for l in lines if "Hot counter" in l))
        self.assertTrue(all("| — | Passed |" in l for l in lines if l.startswith("| Room")))
        rows, _ = parse(fake("counter"))
        with self.assertRaises(ValueError):
            parse(encode([dict(rows[0], setup_refused=""), *rows[1:]]))

    def test_compiled_answers_are_counted_once(self):
        cfg = dict(actors=1, clients=2, seconds=1)
        raw = '20\n["a0","w1",8,"2"]\n["a0","w0",4,"1"]\n'
        with patch("measure_load.subprocess.check_output", return_value=raw):
            result, answers = drive("client", cfg)
        self.assertEqual(answers["w0"], ("a0", "1"))
        self.assertEqual(result, dict(rps=1e8, p50_ns=6, p99_ns=8))
        for bad in (raw.replace("w1", "w0"), raw.splitlines()[0], raw.replace(",8,", ",21,")):
            with patch("measure_load.subprocess.check_output", return_value=bad), self.assertRaises(ValueError):
                drive("client", cfg)

    def test_export_checks_identity_not_just_totals(self):
        acks = [("a", "x", 1), ("a", "y", 2)]
        audit(acks, {"a": "1 x\n2 y"})
        for body in ("", "1 x", "1 x\n2 z", "1 x\n2 x", "1 y\n2 x", "1 x\n1 y", "bad"):
            with self.subTest(body=body), self.assertRaises(ValueError):
                audit(acks, {"a": body})

    def test_missing_earlier_write_is_a_loss_even_with_a_gap(self):
        with self.assertRaisesRegex(ValueError, "lost acknowledged write"):
            audit([("a", "first", 1), ("a", "second", 2)], {"a": "2 second"})

    def test_wake_requires_a_new_instance(self):
        self.assertEqual(cold("cold\n1 x"), "1 x")
        with self.assertRaises(ValueError):
            cold("warm\n1 x")

    def test_every_reader_and_stored_payload(self):
        raw = """roomload 1
meta sockets_connected 2
meta senders 1
meta sent 1
meta acked 1
meta skipped 0
meta overflow 0
meta late_start 0
handshake 101 2
socket 1 1 1 0 0 0 0 0
socket 1 1 1 0 0 0 0 0
seq 1 10 11 15 2
"""
        body = "1 " + "p0 s0 i0 t10 ".ljust(200, "x")
        self.assertEqual(deliveries(raw, body, 2, 1), 5)
        for before, after in (("15 2", "15 1"), ("acked 1", "acked 0"),
                              ("0 0 0 0 0", "0 1 0 0 0"), ("seq 1", "seq 2")):
            with self.assertRaises(ValueError):
                deliveries(raw.replace(before, after), body, 2, 1)
        with self.assertRaises(ValueError):
            deliveries(raw, body.replace("i0", "i1"), 2, 1)


if __name__ == "__main__":
    unittest.main()
