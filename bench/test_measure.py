"""Synthetic runs only. Keep every CSV in memory."""
from contextlib import asynccontextmanager, closing, redirect_stderr, redirect_stdout
import csv
import io
import json
import re
import sqlite3
from pathlib import Path
import sys
import tomllib
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import measure_load
from measure import collect, main, release, smoke_plan
from measure_nodes import APP, GUESTS, Nodes, Restate, placed
from measure_load import Ingress, audit, cold, deliveries, drive, first_write
from measure_table import FIELDS, SETTINGS, parse, schedule, table

PINS = {p: "1.0.0" for p in ("wasmkeep", "workerd", "celld", "rivet", "restate")}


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
    def test_both_bucket_modes_rotate_for_every_case(self):
        for workload in ("counter", "room", "wake", "failover"):
            rows, _ = parse(fake(workload))
            for row in rows:
                self.assertEqual(json.loads(row["settings"])["nodes"], 3 if workload == "failover" else 1,
                                 (row["case"], row["mode"]))
            for case in {r["case"] for r in rows}:
                for mode, writes in (("wasmkeep-bucket", "strict"), ("wasmkeep-gated", "gated")):
                    runs = [r for r in rows if r["case"] == case and r["mode"] == mode]
                    self.assertEqual([int(r["round"]) for r in runs], list(range(1, 6)))
                    self.assertEqual(len({r["position"] for r in runs}), 5)
                    for row in runs:
                        settings = json.loads(row["settings"])
                        self.assertEqual(settings["writes"], writes)
                        self.assertEqual({k: settings[k] for k in SETTINGS["load"][case]},
                                         SETTINGS["load"][case])
            text, failed = table([encode(rows)])
            self.assertFalse(failed)
            self.assertIn("| wasmkeep-gated |", text)
            with self.assertRaises(ValueError):
                parse(encode([r for r in rows if r["mode"] != "wasmkeep-gated"]))

    def test_restate_rotates_only_where_supported(self):
        for workload in ("counter", "failover", "room", "wake"):
            rows, _ = parse(fake(workload))
            runs = [r for r in rows if r["mode"].startswith("restate-")]
            if workload in ("room", "wake"):
                self.assertFalse(runs)
                continue
            mode = "restate-local" if workload == "counter" else "restate-cluster"
            self.assertEqual({r["mode"] for r in runs}, {mode})
            for case in {r["case"] for r in rows}:
                slots = [r["position"] for r in runs if r["case"] == case]
                self.assertEqual(len(slots), 5)
                self.assertEqual(len(set(slots)), 5)
            with self.assertRaises(ValueError):
                parse(encode([r for r in rows if r not in runs]))
        rows, _ = parse(fake("failover"))
        for r in rows:
            if r["mode"] == "restate-cluster":
                r["version"] = "2.0.0"
        with self.assertRaises(ValueError):
            table([fake("counter"), fake("room"), encode(rows)])

    def test_all_before_restate_still_uses_its_own_rotation(self):
        paths = (Path(__file__).parent / "results").glob("*-c683dd6d03d6-measure-counter.csv")
        path, = paths
        rows, _ = parse(io.StringIO(path.read_text()))
        self.assertIn("wasmkeep-gated", {r["mode"] for r in rows})
        self.assertNotIn("restate-local", {r["mode"] for r in rows})

    def test_wrong_node_count_or_write_mode_invalidates_the_suite(self):
        for workload in ("room", "failover"):
            rows, _ = parse(fake(workload))
            for mode in ("wasmkeep-bucket", "wasmkeep-gated"):
                row = next(r for r in rows if r["mode"] == mode)
                original = row["settings"]
                for field, value in (("nodes", 1 if workload == "failover" else 3),
                                     ("writes", "gated" if mode == "wasmkeep-bucket" else "strict")):
                    settings = json.loads(original)
                    settings[field] = value
                    row["settings"] = json.dumps(settings, sort_keys=True, separators=(",", ":"))
                    with self.subTest(workload=workload, mode=mode, field=field), self.assertRaises(ValueError):
                        parse(encode(rows))
                row["settings"] = original

    def test_published_comparison_keeps_the_old_rotation(self):
        paths = sorted((Path(__file__).parent / "results").glob("*-72c36dac070b-measure-*.csv"))
        self.assertEqual(len(paths), 4)
        streams = [io.StringIO(path.read_text()) for path in paths]
        text, failed = table(streams)
        self.assertFalse(failed)
        self.assertIn("wasmkeep-bucket", text)
        self.assertNotIn("wasmkeep-gated", text)
        self.assertNotIn("Selected systems only", text)
        room = next(path for path in paths if path.name.endswith("-room.csv"))
        rows = list(csv.DictReader(io.StringIO(room.read_text())))
        for bad in (rows[:-1], [rows[1], rows[0], *rows[2:]]):
            with self.assertRaises(ValueError):
                parse(encode(bad))
        bucket = next(r for r in rows if r["mode"] == "wasmkeep-bucket")
        bucket["settings"] = bucket["settings"].replace('"nodes":1', '"nodes":3')
        with self.assertRaises(ValueError):
            parse(encode(rows))

    def test_selection_keeps_all_rounds_and_a_loss_still_fails(self):
        systems = ["wasmkeep-gated", "wasmkeep-bucket"]

        def run(mode, case, refused):
            if mode == "wasmkeep-gated":
                raise ValueError("lost acknowledged write")
            return dict(ns=100)
        stream = io.StringIO()
        with redirect_stderr(io.StringIO()):
            self.assertTrue(collect(stream, "failover", PINS, "a" * 40, "vm-disk", run, systems))
        stream.seek(0)
        rows, _ = parse(stream)
        self.assertEqual(len(rows), 10)
        self.assertEqual([r["position"] for r in rows if r["mode"] == "wasmkeep-gated"],
                         ["2", "1", "2", "1", "2"])
        text, failed = table([encode(rows)])
        self.assertTrue(failed)
        line = next(l for l in text.splitlines() if "| wasmkeep-gated |" in l)
        self.assertIn("lost acknowledged write", line)
        self.assertNotIn("[", line)
        with self.assertRaises(ValueError):
            parse(encode(rows[:-1]))

    def test_gated_only_still_requires_three_times_the_audited_rate(self):
        for speed in (299, 300):
            stream = io.StringIO()
            run = Mock(return_value=dict(rps=100, p50_ns=1, p99_ns=2))
            with patch("measure_load.capacity", return_value=speed) as calibration:
                failed = collect(stream, "counter", PINS, "a" * 40, "dedicated-disk", run,
                                 ["wasmkeep-gated"])
            self.assertEqual(failed, speed < 300)
            self.assertEqual(calibration.call_count, 10)
            stream.seek(0)
            rows, _ = parse(stream)
            self.assertEqual([r["case"] for r in rows], ["hot", "many"] * 5)
            self.assertEqual({r["mode"] for r in rows}, {"wasmkeep-gated"})
            self.assertEqual({r["status"] for r in rows}, {"limited by the client" if failed else "ok"})
            text, rejected = table([encode(rows)])
            self.assertEqual(rejected, failed)
            self.assertIn("Selected systems only", text)
            with self.assertRaises(ValueError):
                table([encode(rows), fake("room")])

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


class Selection(unittest.TestCase):
    def test_restate_smoke(self):
        self.assertEqual(smoke_plan("restate", None, None), [
            ("restate-local", "hot"), ("restate-local", "many"), ("restate-cluster", "failover")])
        for case in ("room", "wake"):
            self.assertEqual(smoke_plan("restate", None, [case]), [])
            with self.assertRaises(ValueError):
                list(schedule(case, ["restate-local"]))

    def test_gated_smoke_only_runs_the_requested_case(self):
        @asynccontextmanager
        async def bucket():
            yield {}, None, 1234

        argv = ["measure.py", "smoke", "--system", "wasmkeep-gated", "--case", "hot"]
        with (patch.object(sys, "argv", argv), patch("measure.os.chdir"), patch("measure.build"),
              patch("measure.versions") as versions, patch("measure.check_disk") as disk,
              patch("measure.execute") as run, patch("measure.measure_load.capacity") as capacity,
              patch("hot.local_bucket", bucket), patch("measure.urllib.request.urlopen"),
              redirect_stdout(io.StringIO())):
            self.assertFalse(main())
        versions.assert_called_once_with(True, {"wasmkeep"})
        disk.assert_not_called()
        capacity.assert_called_once()
        run.assert_called_once_with("wasmkeep-gated", "hot", [], True,
                                    {"AWS_ENDPOINT": "http://127.0.0.1:1234"})

    def test_product_smoke_and_local_selection(self):
        plan = smoke_plan("wasmkeep", None, None)
        for mode in ("wasmkeep-bucket", "wasmkeep-gated"):
            self.assertEqual([c for m, c in plan if m == mode], list(SETTINGS["smoke"]))
        self.assertNotIn(("wasmkeep-local", "failover"), plan)
        local = ["wasmkeep-local", "workerd-local"]
        self.assertEqual(smoke_plan(None, local, ["room"]), [(m, "room") for m in local])
        self.assertEqual({m for _, _, _, m in schedule("wake", local)}, set(local))

    def test_invalid_selection_stops_before_build(self):
        for args in (["failover", "--machine", "vm-disk", "--system", "wasmkeep-local"],
                     ["smoke", "--case", "room", "--system", "rivet-bucket"],
                     ["smoke", "--system", "wasmkeep-gated", "--system", "wasmkeep-gated"]):
            with (patch.object(sys, "argv", ["measure.py", *args]), patch("measure.os.chdir"),
                  patch("measure.build") as build, redirect_stderr(io.StringIO()),
                  self.assertRaises(SystemExit) as stopped):
                main()
            self.assertEqual(stopped.exception.code, 2)
            build.assert_not_called()


class Bucket(unittest.TestCase):
    def nodes(self, mode="wasmkeep-gated", case="hot"):
        return Nodes(Path("."), mode, case, True, {}, "s3://measure/trial")

    def status(self, count=1):
        return dict(nodes=[dict(id=f"n{i}", app=APP, live=True, tls=True,
                                words=["history-by-record", "gated"]) for i in range(count)],
                    upgrade=[dict(app=APP, floor="0.31")],
                    apps=[dict(app=APP, manifest_format=12, gated=["ledger"])])

    def test_deploy_checks_every_live_node_first(self):
        for problem in ("format", "floor", "missing", "gated", "history-by-record"):
            nodes = self.nodes()
            status = self.status()
            if problem == "floor":
                status["upgrade"][0]["floor"] = "0.30"
            elif problem == "missing":
                status["nodes"][0]["live"] = False
            elif problem != "format":
                status["nodes"][0]["words"].remove(problem)
            heads = "version 1" if problem == "format" else "recorded-head format is enabled (wasmkeep-owner 2)"
            nodes.wasmkeep = Mock(side_effect=["", heads, json.dumps(status)])
            nodes.children = [Mock()]
            nodes.launch = Mock()
            nodes.ready = Mock()
            with self.subTest(problem=problem), self.assertRaisesRegex(ValueError, "cluster not ready"):
                nodes.start()
            self.assertEqual([c.args[0] for c in nodes.wasmkeep.call_args_list].count("deploy"), 1)

    def test_wrong_manifest_fails_even_on_capable_nodes(self):
        for mode, fmt, classes in (("wasmkeep-gated", 1, []), ("wasmkeep-gated", 12, ["room"]),
                                   ("wasmkeep-bucket", 12, ["ledger"]), ("wasmkeep-bucket", 5, []),
                                   ("wasmkeep-bucket", 9, [])):
            nodes = self.nodes(mode)
            status = self.status()
            status["apps"][0].update(manifest_format=fmt, gated=classes)
            nodes.children = [Mock()]
            nodes.wasmkeep = Mock(return_value=json.dumps(status))
            with self.subTest(mode=mode, fmt=fmt), self.assertRaisesRegex(ValueError, "wrong write mode"):
                nodes.check_cluster(deployed=True)

    def test_same_guest_and_one_server_until_failover_peers_join(self):
        for mode, writes in (("wasmkeep-bucket", "strict"), ("wasmkeep-gated", "gated")):
            for case in ("hot", "many", "room", "wake", "failover"):
                nodes = self.nodes(mode, case)
                guest = "room" if case == "room" else "ledger"
                def command(*args):
                    if args[0] == "app":
                        return "recorded-head format is enabled (wasmkeep-owner 2)"
                    if args[0] == "cluster":
                        status = self.status(len(nodes.children))
                        app = status["apps"][0]
                        if writes == "strict":
                            del app["gated"]
                            app["manifest_format"] = 1
                        else:
                            app["gated"] = [guest]
                        return json.dumps(status)

                nodes.wasmkeep = Mock(side_effect=command)
                nodes.ready = Mock()
                nodes.check_mode = Mock()
                with (patch("measure_nodes.free_port", side_effect=range(100, 109)),
                      patch("measure_nodes.subprocess.Popen") as launch, patch.object(Path, "mkdir")):
                    self.assertEqual(nodes.start()[0], 100)
                    self.assertEqual(launch.call_count, 1)
                    nodes.check_mode.assert_called_once_with(0, (100, launch.return_value))
                    if case == "failover":
                        self.assertEqual(nodes.join_pair(), [103, 106])
                        self.assertEqual(launch.call_count, 3)
                        self.assertEqual([c.args[0] for c in nodes.check_mode.call_args_list], [0, 1, 2])
                for cmd in launch.call_args_list:
                    args = cmd.args[0]
                    self.assertEqual(args[args.index("--app") + 1], APP)
                    self.assertNotIn("--actor", args)
                    self.assertIn("--metrics-listen", args)
                nodes.wasmkeep.assert_has_calls([
                    call("app", "format", "--app", APP), call("cluster", "status", "--json"),
                    call("deploy", "--no-project", "--app", APP, "--actor",
                         f"{guest}={GUESTS}/{guest}.wasm", "--writes", f"{guest}={writes}"),
                    call("cluster", "status", "--json")])

    def test_gated_peer_must_meet_the_same_prerequisites(self):
        for problem in ("missing", "gated", "history-by-record"):
            nodes = self.nodes(case="failover")
            status = self.status(3)
            if problem == "missing":
                status["nodes"][2]["live"] = False
            else:
                status["nodes"][2]["words"].remove(problem)
            nodes.children = [Mock() for _ in range(3)]
            nodes.wasmkeep = Mock(return_value=json.dumps(status))
            nodes.launch = Mock(return_value=(123, None))
            nodes.check_mode = Mock()
            with self.subTest(problem=problem), self.assertRaisesRegex(ValueError, "cluster not ready"):
                nodes.join_pair()

    def test_a_probe_must_write_here_and_answer_in_the_right_mode(self):
        def page(writes, gates):
            return 200, (f"wasmkeep_durable_write_seconds_count {writes}\n"
                         f"wasmkeep_gated_answer_wait_seconds_count {gates}\n")

        for mode, case, gates in (("wasmkeep-gated", "hot", 1), ("wasmkeep-bucket", "room", 0)):
            nodes = self.nodes(mode, case)
            nodes.metrics = [123]
            pair = (456, None)
            nodes.ready = Mock(return_value=pair)
            with (patch("measure_nodes.ask") as ask, patch("measure_nodes.HTTPConnection") as conn,
                  patch("measure_nodes.get", return_value="1 proof") as export):
                response = conn.return_value.getresponse.return_value
                response.status = 200
                response.read.return_value = b"1\n"
                ask.side_effect = [page(0, gates), page(1, 2 * gates)]
                nodes.check_mode(0, pair)
                self.assertEqual(conn.return_value.request.call_args.args[2],
                                 b"proof" if case == "room" else None)
                for bad in (page(1, 1), page(0, 2 * gates), (200, ""), (503, "")):
                    ask.side_effect = [page(0, gates), bad]
                    with self.subTest(mode=mode, bad=bad), self.assertRaises(ValueError):
                        nodes.check_mode(0, pair)
                ask.side_effect = [page(0, gates), page(1, 2 * gates)]
                export.return_value = ""
                with self.assertRaisesRegex(ValueError, "lost acknowledged write"):
                    nodes.check_mode(0, pair)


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

    def test_restate_calls_wait_for_the_ingress_reply(self):
        port = Ingress(1234)
        with patch("measure_load.HTTPConnection") as connect:
            conn = connect.return_value
            response = conn.getresponse.return_value
            response.status = 200
            response.read.side_effect = [b"1", b'"1 a0"']
            self.assertEqual(first_write(port, "a0", []), ("a0", "a0", 1))
            self.assertEqual(measure_load.get(port, "ledger/a0/export"), "1 a0")
            headers = {"content-type": "application/json"}
            self.assertEqual(conn.request.call_args_list, [
                call("POST", "/ledger/a0/increment", '"a0"', headers),
                call("POST", "/ledger/a0/read", "null", headers)])
        with patch("measure_load.subprocess.check_output", return_value='20\n["a0","w0",4,"2"]\n') as run:
            _, answers = drive("client", dict(actors=1, clients=1, seconds=1), port)
            self.assertEqual(answers, {"w0": ("a0", "2")})
            self.assertEqual(run.call_args.args[0][-3:], ["--restate", "--port", "1234"])

    def test_restate_cluster_shares_metadata_and_snapshot_prefix(self):
        nodes = Restate(Path("."), "restate-cluster", "failover", True,
                        {"PATH": ""}, "s3://measure/trial")
        nodes.ready = Mock(side_effect=lambda pair: pair)
        nodes.register = Mock()
        with (patch("measure_nodes.free_port", side_effect=range(100, 110)),
              patch.object(Path, "mkdir"), patch.object(Path, "write_text") as config,
              patch("measure_nodes.subprocess.Popen") as launch):
            nodes.start()
        self.assertEqual(launch.call_count, 4)
        self.assertEqual(len(nodes.join_pair()), 2)
        self.assertEqual(config.call_count, 3)
        for i, saved in enumerate(config.call_args_list):
            data = tomllib.loads(saved.args[0])
            self.assertEqual(data["auto-provision"], i == 0)
            self.assertEqual(data["default-replication"], 2)
            self.assertEqual(data["metadata-client"]["addresses"],
                             [f"http://127.0.0.1:{p}" for p in range(100, 103)])
            self.assertEqual(data["worker"]["snapshots"]["destination"], nodes.bucket)
            env = launch.call_args_list[i].kwargs["env"]
            self.assertEqual(env["RESTATE_DISABLE_TELEMETRY"], "true")
            self.assertEqual(env["RESTATE_BIND_IP"], "127.0.0.1")
            for service in ("ADMIN", "INGRESS"):
                self.assertTrue(env[f"RESTATE_{service}__BIND_ADDRESS"].startswith("127.0.0.1:"))

    def test_restate_seeds_only_keys_run_by_the_victim(self):
        nodes = Restate(Path("."), "restate-cluster", "failover", True, {}, "s3://measure/trial")
        nodes.metrics, nodes.peers = [123], []
        def page(n):
            return 200, (f'restate_invoker_invocation_tasks_total{{status="completed",partition_id="1"}} {n}\n'
                         f'restate_invoker_invocation_tasks_total{{status="started",partition_id="1"}} {n}\n')
        with patch("measure_nodes.ask", side_effect=map(page, [1, 1, 1, 2])), patch(
                "measure_nodes.get", return_value=""):
            self.assertEqual(nodes.owned_names(Ingress(1234), 1), ["a1"])

    def test_restate_rejects_a_move_before_the_kill(self):
        nodes = Mock()
        nodes.completed.side_effect = [10, 12]
        with (patch("measure_load.get", return_value="1 a0"), patch("measure_load.write", return_value=2),
              self.assertRaisesRegex(ValueError, "wrong owner")):
            measure_load.failover(SimpleNamespace(map=map), nodes, [Ingress(1), Ingress(2)], [("a0", "a0", 1)])
        nodes.kill_owner.assert_not_called()

    def test_rivet_uses_the_same_counter_sql(self):
        def statements(path):
            text = (Path(__file__).parent / path).read_text()
            return [' '.join(sql.split()) for sql in re.findall(
                r'["`](CREATE TABLE IF NOT EXISTS ops .*?|INSERT INTO ops .*?|SELECT seq FROM ops .*?)["`]', text, re.S)]
        sql = statements("rivet/server.mjs")
        self.assertEqual(sql, statements("measure/objects.mjs"))
        with closing(sqlite3.connect(":memory:")) as db:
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
