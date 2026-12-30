"""Run with python3 -I bench/test_nodes.py. No cluster needed."""
import argparse
from collections import Counter
import io
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
import nodes  # noqa: E402


class Measurements(unittest.TestCase):
    def test_metrics(self):
        page = """# TYPE wasmkeep_actors_resident gauge
wasmkeep_actors_resident 17
wasmkeep_bucket_requests_total{family="nodes",status="ok",operation="get"} 9
wasmkeep_bucket_requests_total{operation="get",family="nodes",status="not_found"} 3
wasmkeep_bucket_requests_total{operation="put",family="nodes",status="ok"} 4
wasmkeep_bucket_requests_total{operation="get",family="apps",status="ok"} 1
wasmkeep_app_bucket_requests_total{operation="get",family="apps",status="ok"} 1
"""
        count, totals = nodes.metrics(page)
        self.assertEqual(count, 17)
        self.assertEqual(totals, {('get', 'nodes'): 12, ('put', 'nodes'): 4, ('get', 'apps'): 1})
        rows = {}
        start = {'a': Counter({('get', 'nodes'): 2}), 'b': Counter()}
        end = {'a': totals, 'b': totals}
        nodes.bucket(rows, 'rest', start, end, 2)
        self.assertEqual(rows['rest', 'a', 'requests_s.get.nodes'], 5)
        self.assertEqual(rows['rest', 'all', 'requests_s.get.nodes'], 11)
        self.assertEqual(rows['rest', 'all', 'requests_s'], 16)
        nodes.bucket(rows, 'takeover', start, end)
        self.assertEqual(rows['takeover', 'all', 'requests.nodes'], 30)
        with self.assertRaises(RuntimeError):
            nodes.metrics('wasmkeep_actors_resident 17\n')
        with self.assertRaises(ValueError):
            nodes.bucket({}, 'rest', end, start, 2)

    def test_exactly_once(self):
        nodes.check(5, [5, 28], {'a': '5\n28\n', 'b': '5\n28\n'})

    def test_lost(self):
        with self.assertRaisesRegex(ValueError, 'missing'):
            nodes.check(5, [5, 28], {'a': '5\n', 'b': '5\n'})

    def test_doubled(self):
        with self.assertRaisesRegex(ValueError, 'extra'):
            nodes.check(5, [5, 28], {'a': '5\n28\n5\n', 'b': '5\n28\n'})

    def test_only_the_second_node_is_wrong(self):
        with self.assertRaisesRegex(ValueError, 'through b'):
            nodes.check(5, [5, 28], {'a': '5\n28\n', 'b': '5\n5\n'})

    def test_one_read_is_not_enough(self):
        with self.assertRaisesRegex(ValueError, 'two nodes'):
            nodes.check(5, [5, 28], {'a': '5\n28\n'})

    def test_failed_last_size_gives_no_figures(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / 'out.csv'
            argv = ['nodes.py', '--endpoint', 'http://127.0.0.1:5055', '--output', str(output), '--smoke']
            with (patch.object(sys, 'argv', argv), patch('sys.stdout', new_callable=io.StringIO) as out,
                  patch.object(nodes, 'run', side_effect=[{}, ValueError('bad ledger')])):
                with self.assertRaisesRegex(ValueError, 'bad ledger'):
                    nodes.main()
                self.assertFalse(output.exists())
                self.assertEqual(out.getvalue(), '')

    def test_rest_includes_the_scrapes(self):
        clock = 0

        def advance(seconds):
            nonlocal clock
            clock += seconds

        def sample():
            advance(1)
            return 1, Counter({('get', 'nodes'): clock})

        cluster = [Mock(sample=sample) for _ in 'abc']
        for node, name in zip(cluster, 'abc'):
            node.name = name
        rows = {}
        with (patch.object(nodes, 'usage', return_value=(0, 0)), patch.object(nodes, 'sleep', advance),
              patch.object(nodes, 'monotonic', lambda: clock)):
            nodes.rest(rows, cluster, 'abc', 60)
        self.assertEqual(rows['rest', 'all', 'requests_s'], 3)

    def test_queue_time_and_missed_rate(self):
        rows = {}
        pool, node = Mock(), Mock()
        node.name = 'a'
        node.request.return_value = ('a', '')
        # The one scheduled write waits two seconds before a worker takes it.
        clock = 0

        def submit(fn, *args):
            nonlocal clock
            clock = 2
            future = Mock()
            future.result.return_value = fn(*args)
            return future

        pool.submit.side_effect = submit
        with patch.object(nodes, 'monotonic', lambda: clock):
            nodes.load(rows, [node], ['a'], [[]], pool, 1)
        self.assertEqual(rows['load', 'all', 'p50_ms'], 2000)
        self.assertEqual(rows['load', 'all', 'writes_s'], .5)
        self.assertEqual(rows['load', 'all', 'target_met'], 0)

    def test_even_after_watch_is_too_late(self):
        rows = {}
        node = Mock()
        node.name = 'a'
        node.sample.return_value = (1, {})
        with patch.object(nodes, 'monotonic', side_effect=[0, 1, 4]):
            nodes.restart(rows, [node], [[]], Mock(**{'map.return_value': []}), 1)
        self.assertEqual(rows['restart', 'all', 'even'], 0)
        self.assertNotIn(('restart', 'all', 'spread_s'), rows)

    def test_table(self):
        rows = {
            ('rest', 'all', 'actors'): 90,
            ('rest', 'all', 'requests_s'): 12,
            ('rest', 'all', 'rss_bytes'): 36 * 2**20,
            ('rest', 'all', 'cpu_s'): 1.5,
            ('load', 'all', 'forward_share'): .625,
            ('load', 'all', 'writes_s'): 80,
            ('load', 'all', 'target_met'): 0,
            ('load', 'all', 'p50_ms'): 3,
            ('load', 'all', 'p99_ms'): 7,
            ('takeover', 'all', 'median_s'): 14,
            ('takeover', 'all', 'p99_s'): 15,
            ('takeover', 'all', 'worst_s'): 16,
            ('restart', 'a', 'ready_s'): 1,
        }
        other = {**rows, ('restart', 'all', 'spread_s'): 4}
        header, three, six = nodes.table({6: other, 3: rows}).splitlines()
        self.assertIn('node/all', header)
        self.assertEqual(three.split(), ['3', '90', '4.00/12.00', '12.00/36.00', '0.50/1.50',
                                        '62.5', '80.00*', '3.00/7.00', '14.00/15.00/16.00', '1.00/-'])
        self.assertEqual(six.split()[2], '2.00/12.00')
        self.assertEqual(six.split()[-1], '1.00/4.00')

    def test_fixture_only(self):
        local = 'http://127.0.0.1:5055'
        self.assertEqual(nodes.endpoint(local + '/'), local)
        for bad in ('http://192.0.2.1:5055', 'http://user@127.0.0.1:80', local + '?key=x',
                    local + '#fragment', local + '/' + 'bucket', local + '@example.org'):
            with self.subTest(bad=bad), self.assertRaises(argparse.ArgumentTypeError):
                nodes.endpoint(bad)


if __name__ == '__main__':
    unittest.main()
