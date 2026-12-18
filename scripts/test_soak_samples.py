"""Tests for bench/soak_samples.py (run by scripts/check.sh)."""

import csv
import importlib.util
import io
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("soak_samples", ROOT / "bench" / "soak_samples.py")
soak_samples = importlib.util.module_from_spec(spec)
spec.loader.exec_module(soak_samples)

SAMPLES = """at_ms,kind,actor,node,took_ms,value,ran_on
1000,write,1,a,40,7,a
2000,kill,,a,,,
2100,probe,1,b,30,,
2400,probe,1,b,50,,
15000,probe,1,c,100,8,c
15200,probe,1,c,100,9,c
16000,probe,2,b,500,3,b
17000,alarm_fired,3,b,2500,,
80000,ready,,a,4000,,
90000,kill,,b,,,
100000,probe,1,a,1000,10,a
"""


def rows():
    return list(csv.DictReader(io.StringIO(SAMPLES)))


class SoakSamplesTest(unittest.TestCase):
    def test_writable_again_is_the_first_acknowledged_probe_after_the_kill(self):
        kills = soak_samples.per_kill(rows())
        self.assertEqual(len(kills), 2)
        first = kills[0]
        self.assertEqual(first["node"], "a")
        # Actor 1: acknowledged at 15000 + 100 = 13100 ms after the kill;
        # its later acknowledged probe does not count. Actor 2: 14500 ms.
        self.assertEqual(sorted(first["writable_ms"]), [13100, 14500])
        self.assertEqual(first["alarm_late_ms"], [2500])
        self.assertEqual(first["ready_ms"], 4000)
        # Each kill starts afresh: actor 1 counts again after the second.
        self.assertEqual(kills[1]["writable_ms"], [11000])

    def test_the_report_has_a_line_per_kill_and_one_for_all(self):
        lines = soak_samples.report(rows())
        self.assertEqual(lines[0].split(",")[0], "kill")
        self.assertEqual(lines[1], "1,a,2,14500,14500,14500,1,2500,4000")
        self.assertEqual(lines[-1], "all,,3,13100,14500,14500,,,")


def page(**series):
    """A metrics page: `put_wal_ok=3` is put, family wal, status ok."""
    lines = ["# TYPE wasmkeep_bucket_requests_total counter"]
    for name, value in series.items():
        op, family, status = name.split("_", 2)
        lines.append(
            f'wasmkeep_bucket_requests_total{{operation="{op}",status="{status}",family="{family}"}} {value}'
        )
    lines.append('wasmkeep_bucket_request_seconds_count{operation="put",status="ok"} 99')
    return "\n".join(lines) + "\n"


class SoakRequestsTest(unittest.TestCase):
    def write(self, files):
        import tempfile

        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = pathlib.Path(temp.name)
        for name, text in files.items():
            (root / name).write_text(text)
        return root

    def test_requests_are_read_by_operation_family_and_status(self):
        self.assertEqual(
            soak_samples.bucket_requests(page(put_wal_ok=3, get_nodes_not_found=2)),
            {("put", "wal", "ok"): 3, ("get", "nodes", "not_found"): 2},
        )

    def test_requests_are_summed_from_the_start_over_kills_and_restarts(self):
        root = self.write({
            "metrics-start-a.txt": page(put_wal_ok=10, put_nodes_ok=5),
            "metrics-start-b.txt": page(put_wal_ok=100, put_nodes_ok=50),
            # Kill 1 takes a: its own page just before, b's after.
            "metrics-before-kill1-a.txt": page(put_wal_ok=15, put_nodes_ok=6),
            "metrics-kill1-b.txt": page(put_wal_ok=130, put_nodes_ok=60),
            # Kill 2 takes b; a came back and counts from zero.
            "metrics-before-kill2-b.txt": page(put_wal_ok=140, put_nodes_ok=70),
            "metrics-kill2-a.txt": page(put_wal_ok=7, put_nodes_ok=2),
            "metrics-a.txt": page(put_wal_ok=27, put_nodes_ok=12),
            # b came back and counted past its last page: still from zero.
            "metrics-b.txt": page(put_wal_ok=200, put_nodes_ok=80),
        })
        totals = soak_samples.requests(root)
        # a: 5, then 7 from zero, then 20. b: 30, 10, then 200 from zero.
        self.assertEqual(totals[("put", "wal", "ok")], 5 + 7 + 20 + 30 + 10 + 200)
        self.assertEqual(totals[("put", "nodes", "ok")], 1 + 2 + 10 + 10 + 10 + 80)

    def test_a_restart_without_the_page_before_is_read_from_a_lower_count(self):
        root = self.write({
            "metrics-start-a.txt": page(put_wal_ok=10, put_nodes_ok=5),
            "metrics-start-b.txt": page(put_wal_ok=100, put_nodes_ok=50),
            # a is killed first: b's page at that kill, then b's at the
            # second kill, when b itself is killed; a came back and counts
            # from zero again.
            "metrics-kill1-b.txt": page(put_wal_ok=130, put_nodes_ok=60),
            "metrics-kill2-a.txt": page(put_wal_ok=7, put_nodes_ok=2),
            "metrics-a.txt": page(put_wal_ok=27, put_nodes_ok=12),
            "metrics-b.txt": page(put_wal_ok=4, put_nodes_ok=1),
            # No start page: not counted.
            "metrics-c.txt": page(put_wal_ok=1000),
        })
        totals = soak_samples.requests(root)
        # a: start 10, then a restart (7 below 10: counted from 0), 27:
        # 7 + 20. b: 30, then a restart, 4.
        self.assertEqual(totals[("put", "wal", "ok")], 27 + 34)
        self.assertEqual(totals[("put", "nodes", "ok")], 12 + 11)

    def test_the_requests_report_has_a_line_per_series_and_a_rate(self):
        root = self.write({
            "metrics-start-a.txt": page(put_wal_ok=0, get_apps_not_found=0),
            "metrics-a.txt": page(put_wal_ok=60, get_apps_not_found=30),
        })
        self.assertEqual(
            soak_samples.requests_report(root, 60),
            [
                "operation,family,status,requests,per_s",
                "get,apps,not_found,30,0.500",
                "put,wal,ok,60,1.000",
            ],
        )
        self.assertEqual(soak_samples.requests_report(root, None)[1], "get,apps,not_found,30,")

    def test_no_start_page_is_an_error(self):
        root = self.write({"metrics-a.txt": page(put_wal_ok=1)})
        with self.assertRaisesRegex(ValueError, "metrics-start"):
            soak_samples.requests(root)


if __name__ == "__main__":
    unittest.main()
