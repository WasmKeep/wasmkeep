"""Tests for scripts/check-vectors.py, on a repository with two vector files."""
import importlib.util
from pathlib import Path
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parent / 'check-vectors.py'
spec = importlib.util.spec_from_file_location('check_vectors', SCRIPT)
vectors = importlib.util.module_from_spec(spec)
spec.loader.exec_module(vectors)

SOURCE = 'crates/wasmkeep-sdk/src'
FILES = {
    f'{SOURCE}/shard/wire-vectors.txt': 'a|b\n',
    f'{SOURCE}/aggregate/wire-vectors.txt': 'a|b\n',
    f'{SOURCE}/shard/tests.rs': 'fn a() { include_str!("wire-vectors.txt"); }\n',
    f'{SOURCE}/aggregate/tests.rs': 'fn a() { include_str!("wire-vectors.txt"); }\n',
    'sdks/typescript/test/shard.test.ts': f"readFileSync(`../../{SOURCE}/shard/${{name}}-vectors.txt`); lines('wire');\n",
    'sdks/typescript/test/aggregate.test.ts': f'readFileSync("../../{SOURCE}/aggregate/wire-vectors.txt");\n',
    # The helper and its use in two files of one package.
    'sdks/go/shard/shard_test.go': f'os.ReadFile("../../../{SOURCE}/shard/" + name + "-vectors.txt")\n',
    'sdks/go/shard/wire_test.go': 'for _, line := range vectors(t, "wire") {}\n',
    'sdks/go/aggregate/aggregate_test.go': f'os.ReadFile("../../../{SOURCE}/aggregate/" + name)\nvectors(t, "wire-vectors.txt")\n',
    'sdks/python/test/test_wire.py': 'vectors("shard/wire-vectors.txt")\nvectors("aggregate/wire-vectors.txt")\n',
    'sdks/c/test/test.c': 'vectors("shard/wire-vectors.txt");\nvectors("aggregate/wire-vectors.txt");\n',
    'sdks/gaps.txt': '# gaps\ngap maps #12 the maps\ngap classes not-planned the classes\n',
}


class Vectors(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        for path, text in FILES.items():
            self.write(path, text)

    def write(self, path, text):
        path = self.root / path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def excuse(self, line):
        self.write('sdks/gaps.txt', FILES['sdks/gaps.txt'] + line + '\n')

    def fails(self, *parts):
        problems = vectors.check(self.root)
        self.assertEqual(len(problems), 1, problems)
        for part in parts:
            self.assertIn(part, problems[0])

    def test_every_file_read_passes(self):
        self.assertEqual(vectors.check(self.root), [])

    def test_a_new_file_fails_for_every_sdk(self):
        self.write(f'{SOURCE}/shard/new-vectors.txt', 'a\n')
        self.assertEqual(len(vectors.check(self.root)), len(vectors.TESTS))

    def test_a_file_one_sdk_does_not_read(self):
        self.write('sdks/python/test/test_wire.py', 'vectors("shard/wire-vectors.txt")\n')
        self.fails('python does not read aggregate/wire-vectors.txt')

    def test_a_comment_is_not_a_read(self):
        self.write('sdks/python/test/test_wire.py',
                   'vectors("shard/wire-vectors.txt")\n# vectors("aggregate/wire-vectors.txt")\n')
        self.fails('python does not read aggregate/wire-vectors.txt')
        self.write('sdks/python/test/test_wire.py', FILES['sdks/python/test/test_wire.py'])
        self.write('sdks/c/test/test.c', 'vectors("shard/wire-vectors.txt");\n/* aggregate/wire-vectors.txt */\n')
        self.fails('c does not read aggregate/wire-vectors.txt')

    def test_the_same_name_in_another_directory_is_not_a_read(self):
        self.write('sdks/typescript/test/aggregate.test.ts', '')
        self.fails('typescript does not read aggregate/wire-vectors.txt')
        self.write('sdks/typescript/test/aggregate.test.ts', FILES['sdks/typescript/test/aggregate.test.ts'])
        self.write(f'{SOURCE}/aggregate/tests.rs', '')
        self.fails('rust does not read aggregate/wire-vectors.txt')

    def test_a_gap_with_an_issue_or_not_planned_excuses(self):
        self.write('sdks/go/aggregate/aggregate_test.go', '')
        for gap in ('maps', 'classes'):
            self.excuse(f'vectors {gap} go aggregate/wire')
            self.assertEqual(vectors.check(self.root), [])

    def test_a_gap_without_an_issue(self):
        for reason in ('#0', '#', 'later', '12'):
            self.write('sdks/gaps.txt', f'gap maps {reason} the maps\n')
            self.fails('maps needs an open issue')

    def test_an_exception_for_a_file_that_is_read(self):
        self.excuse('vectors maps go,python shard/wire')
        problems = vectors.check(self.root)
        self.assertEqual(len(problems), 2, problems)
        self.assertIn('take it out', problems[0])

    def test_an_exception_for_a_file_or_a_gap_that_is_not_there(self):
        self.excuse('vectors maps go shard/gone')
        self.fails('there is no shard/gone-vectors.txt')
        self.write('sdks/go/aggregate/aggregate_test.go', '')
        self.excuse('vectors other go aggregate/wire')
        self.fails('no gap is named other')

    def test_rust_has_no_exception(self):
        self.write(f'{SOURCE}/aggregate/tests.rs', '')
        self.excuse('vectors maps rust aggregate/wire')
        self.fails('rust is not an SDK that can have a gap')

    def test_a_line_that_is_neither(self):
        self.excuse('vector maps go shard/wire')
        self.fails('not a gap or vectors line')


if __name__ == '__main__':
    unittest.main()
