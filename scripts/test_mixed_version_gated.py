"""The gated rolling check without a server or a writer thread."""
from pathlib import Path
import runpy
import signal
import unittest
from unittest.mock import Mock, call, patch

GATED = runpy.run_path(str(Path(__file__).with_name('mixed-version') / 'gated.py'))
HELD = GATED['HELD']


class Verdict(unittest.TestCase):
    sent = {'first': 'hot', 'last': 'hot', 'other': 'cold'}
    acked = {'first': ('hot', {1}), 'last': ('hot', {2}), 'other': ('cold', {1})}
    rows = {'hot': [(1, 'first'), (2, 'last')], 'cold': [(1, 'other')]}

    def test_the_planted_loss_is_one_real_ack_and_the_input_stays_whole(self):
        changed, lost = GATED['plant'](self.rows, 'hot')
        self.assertEqual(lost, 'last')
        self.assertEqual(HELD.missing(self.sent, self.acked, changed), ({lost}, {}))
        self.assertEqual(HELD.missing(self.sent, self.acked, self.rows), (set(), {}))

    def test_empty_or_unreadable_actor_fails(self):
        for rows in ({}, {'hot': []}):
            with self.assertRaises(HELD.Stop):
                GATED['plant'](rows, 'hot')

    def test_reject_loss_duplicate_and_renumbering(self):
        check = GATED['check_rows']
        check(self.sent, self.acked, self.rows)
        for rows in ([], [(1, 'first')], [(1, 'first'), (2, 'last'), (3, 'last')],
                     [(1, 'last'), (2, 'first')]):
            with self.assertRaises(HELD.Stop):
                check(self.sent, self.acked, {**self.rows, 'hot': rows})
        with self.assertRaises(HELD.Stop):
            check({}, {}, {})
        with self.assertRaises(HELD.Stop):
            check(self.sent, self.acked, {'hot': self.rows['hot']})
        with self.assertRaises(HELD.Stop):
            check(self.sent, {'first': self.acked['first']}, self.rows)


class Writers(unittest.TestCase):
    def test_eight_different_ids_per_actor_and_the_same_id_on_retry(self):
        with patch.object(HELD.Writer, 'start'):
            lanes = [GATED['Lane'](Mock(), 'gated/hot', [1, 2], i) for i in range(8)]
        ids = set()
        for lane in lanes:
            def attempt(port, op, lane=lane):
                if port == 1:
                    return None, 'RemoteDisconnected'
                lane.stopping.set()
                return 1, None
            with patch.object(HELD.Writer, 'attempt', side_effect=attempt) as send:
                with patch.object(lane.stopping, 'wait', return_value=False):
                    lane.run()
            first, again = send.call_args_list
            self.assertEqual(first.args[1], again.args[1])
            self.assertEqual(lane.first, (first.args[1], 'RemoteDisconnected'))
            self.assertNotIn('/', first.args[1])
            ids.add(first.args[1])
        self.assertEqual(len(ids), 8)


class Gate(unittest.TestCase):
    def setUp(self):
        self.proxy = Mock(kept=1, dropped=0, holding=False, shut=())
        self.child = Mock()
        self.c = Mock(proxy={'b': self.proxy}, port={'b': 1}, side={'b': 'old', 'c': 'new', 'd': 'old'}, child={'b': self.child})
        self.c.label.return_value = 'b'
        self.c.get.return_value = 200, '0'
        self.c.metric.return_value = 8
        self.names = GATED['kill'].__globals__
        self.enterContext(patch.dict(self.names, until=lambda test, *_: test(), say=Mock()))

    def test_both_the_upload_and_the_gauge_are_needed(self):
        for kept, answers in [(0, 8), (1, 0), (1, 1)]:
            self.proxy.kept = kept
            self.c.metric.return_value = answers
            with self.assertRaises(HELD.Stop):
                GATED['held'](self.c, 'b', 8)
        self.c.metric.assert_called_with('b', 'wasmkeep_gated_answers')

    def test_one_plain_request_waits_for_its_own_upload(self):
        for early in (False, True):
            with patch('http.client.HTTPConnection') as http, patch('select.select') as ready:
                connection = http.return_value
                answer = connection.getresponse.return_value
                answer.status = 200
                answer.read.return_value = b'ok\n'
                answer.getheader.return_value = 'b'

                def readable(*_):
                    self.assertEqual(self.proxy.shut, ('/actors/gated/test/',))
                    return ([connection.sock] if early else [], [], [])

                ready.side_effect = readable
                if early:
                    with self.assertRaisesRegex(HELD.Stop, 'before its upload'):
                        GATED['plain'](self.c, 'b', 'gated/test')
                    connection.getresponse.assert_not_called()
                else:
                    GATED['plain'](self.c, 'b', 'gated/test')
                    connection.getresponse.assert_called_once()
                connection.request.assert_called_once_with('POST', '/actor/gated/test?t=1')
                self.assertEqual(self.proxy.shut, ())

    def prepare_kill(self):
        lanes = [Mock(first=None) for _ in range(8)]
        self.names.update(plain=Mock(), write=Mock(return_value=lanes))
        self.child.wait.return_value = -signal.SIGKILL

        def die():
            self.assertTrue(self.proxy.holding)
            self.c.metric.assert_called_with('b', 'wasmkeep_gated_answers')
            self.proxy.kept, self.proxy.dropped = 0, 1
            for i, lane in enumerate(lanes):
                lane.first = str(i), 'RemoteDisconnected'

        self.child.kill.side_effect = die
        self.c.load.acknowledged.return_value = set(map(str, range(8)))
        return lanes

    def test_only_kill_after_the_gauge_rises(self):
        self.prepare_kill()
        self.c.metric.return_value = 0
        with self.assertRaises(HELD.Stop):
            GATED['kill'](self.c, 'b', 'c')
        self.child.kill.assert_not_called()

    def test_each_retry_must_be_acknowledged_before_restart(self):
        self.prepare_kill()
        self.c.load.acknowledged.return_value.remove('2')
        with self.assertRaisesRegex(HELD.Stop, 'did not confirm'):
            GATED['kill'](self.c, 'b', 'c')
        self.c.start.assert_not_called()

    def test_the_survivor_must_be_of_the_other_version(self):
        self.prepare_kill()
        with self.assertRaisesRegex(HELD.Stop, 'of one version'):
            GATED['kill'](self.c, 'b', 'd')
        self.child.kill.assert_not_called()

    def test_the_writers_retry_on_a_survivor(self):
        lanes = self.prepare_kill()
        self.c.ports.return_value = [3]
        GATED['kill'](self.c, 'b', 'c')
        self.assertFalse(self.proxy.holding)
        self.assertTrue(all(w.targets == [3] for w in lanes))
        self.c.start.assert_called_once_with('b', 'old')

    def test_every_writer_must_make_progress(self):
        for writers in ({}, {('hot', 1): Mock(confirmed=0)}):
            with self.assertRaises(HELD.Stop):
                GATED['progress'](Mock(writers=writers))


class Roll(unittest.TestCase):
    def test_both_kills_are_between_rolls_and_finalize_is_optional(self):
        run = GATED['run']
        for finalize in (True, False):
            c = Mock(nodes='abc', writers={})
            c.args.finalize = finalize
            order = Mock()
            with patch.dict(run.__globals__, signal=Mock(), say=Mock(), write=order.write,
                            progress=Mock(), verdict=order.verdict, kill=order.kill), patch.object(HELD, 'roll', order.roll):
                run(c)
            self.assertEqual([x for x in order.mock_calls if x[0] != 'write'], [
                call.roll(c, 'a', 'gated'), call.kill(c, 'b', 'a'), call.roll(c, 'b', 'gated'),
                call.kill(c, 'a', 'c'), call.roll(c, 'c', 'gated'), call.verdict(c)])
            self.assertEqual([args.args[-1] for args in order.write.call_args_list], [8, 8, 1, 1, 1])
            self.assertIn('gated=gated', c.cli.call_args_list[1].args)
            self.assertEqual(any('finalize' in a.args for a in c.cli.call_args_list), finalize)


if __name__ == '__main__':
    unittest.main()
