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

    def fixture(self, apps):
        counts = Counter()
        for node in 'abc':
            for app in range(apps):
                counts['get', f'nodes/{node}-{app}', 200] = 44 * apps
        counts['get', 'control/changed', 404] = 40 * apps
        for app in range(apps):
            counts['get', f'state/idle/app{app}/blob-usage', 404] = 2
            for key in ('current', 'deleted', 'restoring', 'recreated', 'restored', 'secrets/current'):
                counts['get', f'apps/idle/app{app}/{key}', 200 if key == 'current' else 404] = 40
        return counts

    def test_one_and_two_apps_include_negative_gets(self):
        for apps, total, missing in [(1, 414, 242), (2, 1092, 484)]:
            counts = self.fixture(apps)
            rates = bench.check_get_model(counts, apps, 120)
            self.assertAlmostEqual(sum(rates.values()), total / 120)
            self.assertEqual(sum(c for (_, _, status), c in counts.items() if status == 404), missing)

    def test_a_minute_read_is_caught_once_to_three_times_by_phase(self):
        # A read once a minute falls once, twice or three times in a
        # 120 s window, by where the window starts: one event either way
        # per key, not a rate miss.
        for apps in (1, 2):
            for caught in (1, 3):
                counts = self.fixture(apps)
                for app in range(apps):
                    counts['get', f'state/idle/app{app}/blob-usage', 404] = caught
                bench.check_get_model(counts, apps, 120)

    def test_a_minute_read_is_checked_per_key(self):
        # Two apps: one app's minute read missing is not made up by the
        # other's extra reads.
        for other in (3, 4):
            counts = self.fixture(2)
            counts['get', 'state/idle/app0/blob-usage', 404] = 0
            counts['get', 'state/idle/app1/blob-usage', 404] = other
            with self.assertRaisesRegex(AssertionError, 'app0/blob-usage'):
                bench.check_get_model(counts, 2, 120)
        counts = self.fixture(1)
        counts['get', 'state/idle/app0/blob-usage', 404] = 4
        with self.assertRaisesRegex(AssertionError, 'blob-usage'):
            bench.check_get_model(counts, 1, 120)

    def test_omitted_safety_reads_fail(self):
        for key in ('restoring', 'recreated', 'restored'):
            counts = self.fixture(1)
            del counts['get', f'apps/idle/app0/{key}', 404]
            with self.assertRaisesRegex(AssertionError, key):
                bench.check_get_model(counts, 1, 120)

    def test_peer_bodies_read_per_app_or_once_per_process(self):
        # Before shared reads every app's runtime reads each body once a
        # period and at its scheduled listing (`apps` readers of each key);
        # with them the process reads each once. Both pass; others fail.
        for apps, per_key, reads in [(1, 44, 1), (2, 88, 2), (2, 44, 1), (3, 132, 3), (3, 44, 1)]:
            counts = self.fixture(apps)
            for node in 'abc':
                for app in range(apps):
                    counts['get', f'nodes/{node}-{app}', 200] = per_key
            self.assertEqual(bench.peer_reads_per_period(counts, apps, 120), reads)
            rates = bench.check_get_model(counts, apps, 120)
            self.assertAlmostEqual(rates['nodes'], reads * apps * 1.1)
        for per_key in (66, 22, 110):
            counts = self.fixture(2)
            for node in 'abc':
                for app in range(2):
                    counts['get', f'nodes/{node}-{app}', 200] = per_key
            with self.assertRaisesRegex(AssertionError, 'nodes'):
                bench.check_get_model(counts, 2, 120)

    def test_peer_bodies_read_unevenly_or_missing_fail(self):
        counts = self.fixture(2)
        counts['get', 'nodes/a-0', 200] = 44
        with self.assertRaisesRegex(AssertionError, 'nodes'):
            bench.check_get_model(counts, 2, 120)
        counts = self.fixture(2)
        del counts['get', 'nodes/c-1', 200]
        with self.assertRaisesRegex(AssertionError, 'nodes'):
            bench.check_get_model(counts, 2, 120)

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

    def test_extra_requests_and_unknown_keys_fail(self):
        counts = self.fixture(1)
        counts['get', 'apps/idle/app0/current', 200] *= 2
        with self.assertRaisesRegex(AssertionError, 'current'):
            bench.check_get_model(counts, 1, 120)
        counts = self.fixture(1)
        counts['get', 'unexpected', 200] = 1
        with self.assertRaisesRegex(AssertionError, 'unmodeled GET'):
            bench.check_get_model(counts, 1, 120)


if __name__ == '__main__':
    unittest.main()
