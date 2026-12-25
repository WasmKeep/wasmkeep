"""The parts of scripts/mixed-version/peer-held.py that need no node: what it
reads, its proxy, and that its verdict tells a lost write from a doubled one."""
import http.client
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import runpy
import socket
import threading
import time
import unittest

HELD = runpy.run_path(str(Path(__file__).with_name('mixed-version') / 'peer-held.py'))


class Records(unittest.TestCase):
    def test_a_held_record_names_its_witness(self):
        body = 'wasmkeep-owner 3\nb 0123456789abcdef\n7\n12 34\nwitness c 00112233445566778899aabbccddeeff\n'
        self.assertEqual(HELD['record_of'](body), {'holder': 'b', 'generation': 7, 'witness': 'c'})

    def test_a_free_one_and_none(self):
        self.assertEqual(HELD['record_of']('wasmkeep-owner 2\n-\n8\n12 34\n'), {'holder': None, 'generation': 8, 'witness': None})
        self.assertIsNone(HELD['record_of']('')['generation'])

    def test_the_tail_a_takeover_read(self):
        line = ("2026-12-24T11:49:19.500000Z  INFO wasmkeep: sealed the actor's tail on its witness: uploading what it held before the restore "
                'app=mv/held actor=ledger/x-1 witness=c store=00ff generation=3 segments=4\n')
        [(witness, segments, when)] = HELD['sealed'](line, 'x-1')
        self.assertEqual((witness, segments, when % 60), ('c', 4, 19.5))
        self.assertEqual(HELD['sealed'](line, 'x-10'), [])
        self.assertEqual(HELD['sealed'](line, '1'), [])


class ReadEarly(unittest.TestCase):
    def test_only_that_actor_and_that_time(self):
        path = '/b/held/state/mv/held/actors/ledger/{}/wal/1.ltx'.format
        reads = [(1.0, path('x-1')), (3.0, path('x-1')), (3.0, path('x-10')), (9.0, path('x-1'))]
        self.assertEqual(HELD['read_between'](reads, 'x-1', 2, 5), 1)


class Verdict(unittest.TestCase):
    SENT = {'x-1': 'x', 'x-2': 'x', 'x-3': 'x'}
    ACKED = {'x-1': ('x', {1}), 'x-2': ('x', {2})}

    def missing(self, rows):
        return HELD['missing'](self.SENT, self.ACKED, {'x': rows})

    def test_all_there_once(self):
        self.assertEqual(self.missing([(1, 'x-1'), (2, 'x-2')]), (set(), {}))

    def test_one_not_acknowledged_may_be_there(self):
        self.assertEqual(self.missing([(1, 'x-1'), (2, 'x-2'), (3, 'x-3')]), (set(), {}))

    def test_a_lost_one(self):
        self.assertEqual(self.missing([(1, 'x-1')]), ({'x-2'}, {}))

    def test_a_doubled_one_is_not_a_lost_one(self):
        self.assertEqual(self.missing([(1, 'x-1'), (2, 'x-2'), (3, 'x-2')]), (set(), {'duplicates': 1}))

    def test_another_number_than_acknowledged(self):
        self.assertEqual(self.missing([(1, 'x-2'), (2, 'x-1')]), (set(), {'acknowledged_wrong_seq': 2}))


class KeptBack(unittest.TestCase):
    """What the owner's proxy keeps back must never reach the bucket once the
    owner is dead, or no tail would be on the witness alone."""

    def setUp(self):
        got = self.got = []

        class Bucket(BaseHTTPRequestHandler):
            def do_PUT(self):
                self.rfile.read(int(self.headers['Content-Length']))
                got.append(self.path)
                self.send_response(200)
                self.send_header('Content-Length', '0')
                self.end_headers()

            def log_message(self, *_):
                pass
        self.bucket = HTTPServer(('127.0.0.1', 0), Bucket)
        threading.Thread(target=self.bucket.serve_forever, daemon=True).start()
        self.proxy = HELD['Proxy'](self.bucket.server_address)

    def tearDown(self):
        for server in (self.proxy, self.bucket):
            server.shutdown()
            server.server_close()

    def put(self, path):
        connection = http.client.HTTPConnection(*self.proxy.server_address, timeout=5)
        self.addCleanup(connection.close)
        connection.request('PUT', path, b'x')
        return connection

    def test_a_dead_senders_history_is_dropped_and_its_lease_is_not(self):
        self.proxy.holding = True
        kept = self.put('/b/held/state/mv/held/actors/ledger/x/wal/1.ltx')
        self.assertEqual(self.put('/b/held/nodes/b').getresponse().status, 200)
        deadline = time.monotonic() + 5
        while self.proxy.kept == 0 and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(self.proxy.kept, 1)
        kept.sock.shutdown(socket.SHUT_RDWR)
        kept.close()
        while self.proxy.kept and time.monotonic() < deadline:
            time.sleep(0.01)
        self.proxy.holding = False
        time.sleep(0.1)
        self.assertEqual((self.proxy.kept, self.proxy.dropped), (0, 1))
        self.assertEqual(self.got, ['/b/held/nodes/b'])

    def test_a_living_sender_is_only_delayed(self):
        self.proxy.holding = True
        kept = self.put('/b/held/state/mv/held/actors/ledger/x/wal/1.ltx')
        time.sleep(0.2)
        self.assertEqual(self.got, [])
        self.proxy.holding = False
        self.assertEqual(kept.getresponse().status, 200)
        self.assertEqual(len(self.got), 1)



class Tail(unittest.TestCase):
    """The owner is killed only once each actor has its writes on the witness."""

    def setUp(self):
        test = self
        self.killed, self.goes, self.slow = [], 0, 1

        class Writer:
            going = threading.Event()

            def pause(self):
                return True

        class Proxy:
            passed = dropped = kept = 0
            holding = False

        class Load:
            def acknowledged(self, _actor, since):
                if since not in test.sinces:
                    test.sinces.append(since)
                return set() if len(test.sinces) <= test.slow else {'1', '2', '3'}

        class Child:
            def kill(self):
                test.killed.append(len(test.sinces))

            def wait(self):
                return 0

        class Cluster:
            proxy, child, load, writers = {'a': Proxy()}, {'a': Child()}, Load(), {'x': Writer()}

            def label(self, node):
                return node

        self.sinces, self.cluster, self.said = [], Cluster(), []
        run = HELD['tail_on_witness']
        self.run_it = lambda: run(self.cluster, 'a', ['x'])
        names = run.__globals__
        self.addCleanup(names.update, {'say': names['say'], 'time': names['time']})
        names['say'] = lambda kind, text='': self.said.append(kind)

        class Quick:
            time = staticmethod(time.time)
            monotonic = staticmethod(lambda: time.monotonic() * 20)
            sleep = staticmethod(lambda s: time.sleep(min(s, 0.01)))
        names['time'] = Quick

    def test_a_slow_witness_is_asked_again_before_the_kill(self):
        self.assertEqual(self.run_it(), {'x': {'1', '2', '3'}})
        self.assertEqual((self.killed, self.said), ([2], ['NOTE', 'PASS']))

    def test_one_that_stays_slow_fails(self):
        self.slow = 99
        self.run_it()
        self.assertEqual((self.killed, self.said[-1], self.said.count('NOTE')), ([5], 'FAIL', 4))

if __name__ == '__main__':
    unittest.main()
