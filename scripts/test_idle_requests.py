"""The idle bench must account for all GETs, including negative probes."""
from collections import Counter
import importlib.util
import io
from types import SimpleNamespace
import threading
from unittest.mock import Mock, patch
from urllib.parse import urlsplit
from pathlib import Path
import re
import unittest

spec = importlib.util.spec_from_file_location(
    'idle_requests', Path(__file__).resolve().parents[1] / 'bench/idle-requests.py')
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)


class IdleAccounting(unittest.TestCase):
    def test_proxy_counts_success_missing_and_list_separately(self):
        server = SimpleNamespace(endpoint=urlsplit('http://127.0.0.1:5055'),
                                 counts=Counter(), lock=threading.Lock())
        for path, status in [('/bucket/nodes/a', 200), ('/bucket/apps/idle/app0/deleted', 404),
                             ('/bucket?list-type=2&prefix=nodes%2F', 200)]:
            handler = bench.Handler.__new__(bench.Handler)
            handler.server, handler.command, handler.path = server, 'GET', path
            handler.headers = {}
            handler.rfile, handler.wfile = io.BytesIO(), io.BytesIO()
            handler.send_response = Mock()
            handler.send_header = Mock()
            handler.end_headers = Mock()
            response = Mock(status=status)
            response.read.return_value = b'body'
            response.getheaders.return_value = []
            with patch.object(bench, 'HTTPConnection') as connection:
                connection.return_value.getresponse.return_value = response
                handler.forward()
                connection.return_value.close.assert_called_once()
            handler.send_response.assert_called_once_with(status)
            self.assertEqual(handler.wfile.getvalue(), b'body')
        self.assertEqual(server.counts, {
            ('get', 'nodes/a', 200): 1,
            ('get', 'apps/idle/app0/deleted', 404): 1,
            ('list', 'nodes/', 200): 1,
        })

    def fixture(self, apps, node='b', elapsed=120):
        """The window of a node that does what the model says."""
        found = re.compile(r'nodes/|apps/.*/changed$|.*/current$')
        counts = Counter()
        for (op, key), (_, rate) in bench.model(apps, node).items():
            present = op != 'get' or (found.match(key) and 'secrets' not in key)
            counts[op, key, 200 if present else 404] = round(rate * elapsed)
        return counts

    def test_the_model_is_what_a_node_was_seen_to_send(self):
        # The totals of 120 s of a real run with one app, on nodes a and b.
        for node, lists in [('a', 24), ('b', 14)]:
            counts = self.fixture(1, node)
            total = Counter()
            for (op, _, status), count in counts.items():
                total[op] += count
                total[status] += count
            self.assertEqual((total['get'], total[404], total['put'], total['list']),
                             (226, 52, 60, lists))
            bench.check_model(counts, 1, node, 120)

    def test_periodic_process_requests_are_shared(self):
        for apps in (1, 2, 5, 10):
            self.assertAlmostEqual(bench.model_rates(apps, 'b')['get', 'nodes'],
                                   1.1 * apps + 3 * apps / 86400)
            for node, lists in [('a', 12), ('b', 4)]:
                counts = self.fixture(apps, node)
                self.assertEqual(counts['list', 'nodes/', 200], lists)
                self.assertEqual(counts['get', 'control/changed', 404], 40)
                self.assertEqual(counts['list', 'control/drain/', 200], 2)
                bench.check_model(counts, apps, node, 120)
        # A return to one discovery per app.
        counts = self.fixture(10)
        counts['get', 'nodes/c-9', 200] = 80
        with self.assertRaisesRegex(AssertionError, 'GET nodes/'):
            bench.check_model(counts, 10, 'b', 120)

    def test_only_the_usage_collector_checks_its_own_clock(self):
        counts = self.fixture(10, 'a')
        counts['head', 'nodes/a-0', 200] = 1
        bench.check_model(counts, 10, 'a', 120)
        counts['head', 'nodes/a-0', 200] = 2
        with self.assertRaisesRegex(AssertionError, 'HEAD nodes/a-0'):
            bench.check_model(counts, 10, 'a', 120)

    def test_one_more_request_a_period_fails(self):
        for op, key in bench.model(1, 'a'):
            counts = self.fixture(1, 'a')
            status = next(s for o, k, s in counts if (o, k) == (op, key))
            counts[op, key, status] += 40
            with self.assertRaisesRegex(AssertionError, key):
                bench.check_model(counts, 1, 'a', 120)

    def test_a_slow_request_is_caught_once_to_three_times_by_phase(self):
        # Once a minute falls once, twice or three times in 120 s, by where
        # the window starts: checked for each key, so that one app's missing
        # read is not made up by another's.
        for caught in (1, 3):
            counts = self.fixture(2)
            counts['get', 'state/idle/app0/blob-usage', 404] = caught
            bench.check_model(counts, 2, 'b', 120)
        for caught in (0, 4):
            counts = self.fixture(2)
            counts['get', 'state/idle/app0/blob-usage', 404] = caught
            with self.assertRaisesRegex(AssertionError, 'app0/blob-usage'):
                bench.check_model(counts, 2, 'b', 120)

    def test_usage_is_counted_once_per_turn_under_the_correct_node(self):
        counts = self.fixture(1)
        key = 'usage/idle/app0/2026-12-27/b-0-' + '0' * 32
        counts['put', key, 200] = 1
        bench.check_model(counts, 1, 'b', 120)
        counts['put', key, 200] = 2
        with self.assertRaisesRegex(AssertionError, 'PUT usage/'):
            bench.check_model(counts, 1, 'b', 120)
        counts['put', key.replace('b-0', 'c-0'), 200] = 1
        with self.assertRaisesRegex(AssertionError, 'unmodeled'):
            bench.check_model(counts, 1, 'b', 120)

    def test_a_missing_or_unknown_request_fails(self):
        for pointer in bench.POINTERS:
            counts = self.fixture(1)
            for status in (200, 404):
                del counts['get', f'apps/idle/app0/{pointer}', status]
            with self.assertRaisesRegex(AssertionError, pointer):
                bench.check_model(counts, 1, 'b', 120)
        for op, key in [('get', 'unexpected'), ('head', 'nodes/a-0'), ('put', 'nodes/a-0'),
                        ('list', 'state/idle/app0/blob-sweeps/')]:
            counts = self.fixture(1)
            counts[op, key, 200] = 1
            with self.assertRaisesRegex(AssertionError, 'unmodeled'):
                bench.check_model(counts, 1, 'b', 120)
        counts = self.fixture(1)
        counts['put', 'nodes/b-0', 503] = 1
        with self.assertRaisesRegex(AssertionError, 'unexpected PUT status'):
            bench.check_model(counts, 1, 'b', 120)

    def test_the_growth_says_what_each_app_more_adds(self):
        rows = {apps: bench.model_rates(apps, 'b') for apps in (1, 2, 5, 10)}
        table = bench.growth(rows).splitlines()
        self.assertEqual(len(table), 6)
        self.assertTrue(table[2].startswith('| 1 | 1.10 | 0.78 | 0.50 |'), table[2])
        more = [float(line.split('|')[-2]) for line in table[3:]]
        self.assertEqual(more, [2.12, 2.12, 2.12])

    def test_key_family_matches_the_servers(self):
        source = (Path(__file__).resolve().parents[1]
                  / 'crates/wasmkeep-server/src/counted_store.rs').read_text()
        table = source.split('fn key_family_is_read_at_its_place')[1].split('] {')[0]
        cases = re.findall(r'\(\s*"([^"]*)",\s*"([a-z]+)",?\s*\)', table)
        self.assertGreater(len(cases), 15)
        for key, family in cases:
            self.assertEqual(bench.key_family(key), family, key)
        families = source.split('pub(crate) const FAMILIES')[1].split('];')[0]
        self.assertEqual(set(re.findall(r'"([a-z]+)"', families)), set(bench.FAMILIES))

    def test_metrics_are_read_by_operation_family_and_status(self):
        page = '\n'.join([
            '# TYPE wasmkeep_bucket_requests_total counter',
            'wasmkeep_bucket_requests_total{operation="get",status="ok",family="nodes"} 7',
            'wasmkeep_bucket_requests_total{operation="get",status="not_found",family="control"} 3',
            'wasmkeep_bucket_requests_total{operation="list",status="ok",family="nodes"} 1',
            'wasmkeep_bucket_request_seconds_count{operation="get",status="ok"} 10',
        ])
        with patch.object(bench, 'http', return_value=page):
            self.assertEqual(bench.metrics('127.0.0.1:1'), {
                ('get', 'nodes', 'ok'): 7,
                ('get', 'control', 'not_found'): 3,
                ('list', 'nodes', 'ok'): 1,
            })
        with patch.object(bench, 'http', return_value='wasmkeep_up 1\n'):
            with self.assertRaisesRegex(RuntimeError, 'no bucket metrics'):
                bench.metrics('127.0.0.1:1')

    def test_wire_and_metrics_agree_by_family(self):
        wire = Counter({('get', 'nodes/a-0', 200): 40, ('get', 'control/changed', 404): 40,
                        ('list', 'state/idle/app0/moves/', 200): 20, ('put', 'nodes/a-0', 200): 40})
        metric = Counter({('get', 'nodes', 'ok'): 40, ('get', 'control', 'not_found'): 40,
                          ('list', 'moves', 'ok'): 20, ('put', 'nodes', 'ok'): 40})
        self.assertEqual(bench.by_family(wire), metric)
        bench.check_families(wire, metric)
        # A boundary of a few requests between the two snapshots is allowed.
        bench.check_families(wire, metric + Counter({('get', 'nodes', 'ok'): 3}))
        with self.assertRaisesRegex(AssertionError, 'get (apps|control) not_found'):
            bench.check_families(wire, metric - Counter({('get', 'control', 'not_found'): 40})
                                 + Counter({('get', 'apps', 'not_found'): 40}))
        # A request the server could not attribute fails, however few.
        with self.assertRaisesRegex(AssertionError, 'other'):
            bench.check_families(wire + Counter({('get', 'elsewhere/x', 200): 1}),
                                 metric + Counter({('get', 'other', 'ok'): 1}))


if __name__ == '__main__':
    unittest.main()
