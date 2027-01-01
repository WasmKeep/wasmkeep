"""The parts of scripts/mixed-version/stopped-pair.py that need no node: that its
verdict tells a lost write from a doubled one, and an alarm that ran twice or never."""
from pathlib import Path
import runpy
import unittest
from unittest.mock import MagicMock, Mock, patch

PAIR = runpy.run_path(str(Path(__file__).with_name('mixed-version') / 'stopped-pair.py'))


class Classes(unittest.TestCase):
    def test_gated_needs_an_old_side_of_at_least_031(self):
        for label, gated in [('0.19.1', False), ('0.30.9', False), ('0.31.0', True),
                             ('0.31.1', True), ('0.100.0', True), ('1.0.0', True)]:
            for held in (False, True):
                with self.subTest(label=label, held=held):
                    classes = PAIR['ledger_classes'](label, held)
                    self.assertEqual(classes, ['strict', 'batch'] + ['held'] * held + ['gated'] * gated)

    def test_only_one_note_for_both_apps_when_the_old_side_has_no_gated_class(self):
        run = PAIR['run']
        for label, count in [('0.30.0', 1), ('0.31.0', 0)]:
            apps = [Mock(classes=PAIR['ledger_classes'](label, held)) for held in (True, False)]
            say = Mock()
            with patch.dict(run.__globals__, say=say, make=Mock(), each=Mock(), refused=Mock()):
                run(Mock(old_label=label, race=False, refused='stop'), apps)
            self.assertEqual(say.call_count, count)
            if count:
                self.assertEqual(say.call_args.args[0], 'NOTE')
                self.assertIn('no gated class', say.call_args.args[1])

    def test_each_deploy_uses_the_ledger_and_its_write_mode(self):
        for held in (False, True):
            for label in ('0.30.0', '0.31.0'):
                app = MagicMock(held=held, classes=PAIR['ledger_classes'](label, held))
                app.args.ledger = 'ledger.wasm'
                for side in ('old', 'new', 'previous'):
                    PAIR['App'].deploy(app, side, 'test')
                    words = app.cli.call_args.args
                    for flag, value in [('--actor', 'gated=ledger.wasm'), ('--writes', 'gated=gated'),
                                        ('--access', 'gated=open')]:
                        self.assertEqual((flag, value) in zip(words, words[1:]), label == '0.31.0')


class Verdict(unittest.TestCase):
    SENT = {'x-1': 'x', 'x-2': 'x', 'x-3': 'x'}
    ACKED = {'x-1': ('x', {1}), 'x-2': ('x', {2})}

    def judge(self, rows):
        return PAIR['judge'](self.SENT, self.ACKED, {'x': rows})

    def test_all_there_once(self):
        self.assertEqual(self.judge([(1, 'x-1'), (2, 'x-2')]), '')

    def test_one_not_acknowledged_may_be_there(self):
        self.assertEqual(self.judge([(1, 'x-1'), (2, 'x-2'), (3, 'x-3')]), '')

    def test_a_lost_one_is_named(self):
        said = self.judge([(1, 'x-1')])
        self.assertIn('1 acknowledged writes lost', said)
        self.assertIn('x-2', said)

    def test_a_doubled_one_is_no_lost_one(self):
        said = self.judge([(1, 'x-1'), (2, 'x-2'), (3, 'x-2')])
        self.assertIn('duplicates 1', said)
        self.assertNotIn('lost', said)


class Race(unittest.TestCase):
    def test_overlap_in_the_wait_is_fatal_even_if_one_then_withdraws(self):
        app = Mock(nodes='ef', app='mv/race')
        says = Mock(side_effect=['serves', 'serves', 'serves', 'older than the floor'])
        with self.assertRaises(PAIR['Stop']):
            PAIR['race_state'](app, says)


class Alarms(unittest.TestCase):
    def test_only_an_alarm_due_after_the_last_stop_counts(self):
        for due, count in ((999, 0), (1000, 0), (1001, 1)):
            app = Mock(nodes='a', child={'a': Mock()}, alarms={}, down=[])
            app.must.return_value = str(due)
            app.check.side_effect = lambda what, good: good
            app.alarm.side_effect = lambda name, ms: app.alarms.update({name: 10000})
            with patch('time.time', return_value=1), patch('time.sleep'):
                PAIR['App'].stop_all(app, 'old')
            self.assertEqual(len(app.down), count)

    def test_only_once_is_right(self):
        read = {'once': ('1', '1'), 'never': ('0', '0'), 'twice': ('2', '2'), 'again': ('1', '2')}
        self.assertEqual(sorted(PAIR['alarms_wrong'](read)), ['again', 'never', 'twice'])


class Both(unittest.TestCase):
    def test_what_goes_wrong_in_one_app_ends_the_run(self):
        class App:
            app = 'mv/x'
        for wrong in (PAIR['Stop']('no'), OSError('no'), KeyError('no')):
            def do(_, wrong=wrong):
                raise wrong
            with self.assertRaises(PAIR['Stop']) as said:
                PAIR['each']([App], do)
            self.assertIn('mv/x', str(said.exception))


class Counters(unittest.TestCase):
    def test_each_node_counts(self):
        read = {('c0', 'a'): '3', ('c0', 'b'): '2', ('c1', 'a'): '5', ('c1', 'b'): '5'}
        self.assertEqual(PAIR['counters_wrong']({'c0': 3, 'c1': 5}, read), {('c0', 'b'): '2'})


class Files(unittest.TestCase):
    def test_the_sum_is_that_of_the_bytes(self):
        for size in (0, 1, 250, 251, 252, 9 << 20):
            data = (bytes(range(251)) * (size // 251 + 1))[:size]
            self.assertEqual(PAIR['summed'](size), f'size={size} read={size} sum={sum(data)}')


if __name__ == '__main__':
    unittest.main()
