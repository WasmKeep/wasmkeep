"""Tests for scripts/check-call-stack.py: where a module's call stack is."""
import importlib.util
import pathlib
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parent / 'check-call-stack.py'
spec = importlib.util.spec_from_file_location('check_call_stack', SCRIPT)
check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check)


def component(pointer, data):
    """What wasm-tools prints of a component: its main module, then the adapter."""
    segments = ''.join(f'    (data $.d (;{i};) (i32.const {at}) "x")\n' for i, at in enumerate(data))
    return ('(component\n  (core module $main (;0;)\n'
            f'    (global $__stack_pointer (;0;) (mut i32) i32.const {pointer})\n{segments}  )\n'
            '  (core module $adapter (;1;)\n    (global (;0;) (mut i32) i32.const 0)\n'
            '    (data (;0;) (i32.const 8) "y")\n  )\n)\n')


class CallStack(unittest.TestCase):
    def verdict(self, *args):
        return check.verdict(*check.layout(component(*args)))

    def test_below_the_data(self):
        self.assertIsNone(self.verdict(1048576, [1048576, 1050000]))

    def test_above_the_data(self):
        self.assertIn('--stack-first', self.verdict(70928, [1024, 3584]))

    def test_a_module_it_cannot_read(self):
        self.assertIn('not a module', self.verdict(65536, []))


if __name__ == '__main__':
    unittest.main()
