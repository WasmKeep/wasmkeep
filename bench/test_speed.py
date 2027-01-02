"""Tests for bench/speed.py: what it counts as slower. No server is started."""
import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location('speed', Path(__file__).with_name('speed.py'))
speed = importlib.util.module_from_spec(spec)
spec.loader.exec_module(speed)


class Compare(unittest.TestCase):
    def run_with(self, *more):
        """`more`: for each measurement of a case, the cost after to 1 before."""
        left = list(more)
        whole = speed.measure, speed.CASES
        speed.CASES = {'a case': None}
        speed.measure = lambda *_: [(1e-4, 1e-4), (left.pop(0) * 1e-4, 1e-4)]
        try:
            return speed.compare(None, 1, 0, 10, lambda _: None), left
        finally:
            speed.measure, speed.CASES = whole

    def test_within_the_limit_is_measured_once(self):
        self.assertEqual(self.run_with(1.09, 9), ([], [9]))

    def test_over_the_limit_once_is_chance(self):
        self.assertEqual(self.run_with(1.5, 1.02), ([], []))

    def test_over_the_limit_twice_is_slower(self):
        self.assertEqual(self.run_with(1.5, 1.11), (['a case'], []))

    def test_faster_is_never_slower(self):
        self.assertEqual(self.run_with(0.2), ([], []))


class Measure(unittest.TestCase):
    def test_the_sides_take_turns_and_each_gets_its_own_cost(self):
        order = []
        whole = speed.one_round

        def one_round(side, _case, _seconds):
            order.append(side)
            # A slower machine in the second half meets both sides.
            slow = 2 if len(order) > 4 else 1
            return {'old': 10, 'new': 20}[side] * slow, 5, slow

        speed.one_round = one_round
        try:
            old, new = speed.measure(('old', 'new'), None, 4, 0)
        finally:
            speed.one_round = whole
        self.assertEqual(order, ['old', 'new', 'new', 'old'] * 2)
        self.assertEqual(new[0] / old[0], 2)
        self.assertEqual(old[0], (10 + 10 + 20 + 20) / 20)


if __name__ == '__main__':
    unittest.main()
