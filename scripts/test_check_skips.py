"""Tests for scripts/check-skips.py, on a repository with two tests."""
import importlib.util
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parent / 'check-skips.py'
spec = importlib.util.spec_from_file_location('check_skips', SCRIPT)
skips = importlib.util.module_from_spec(spec)
spec.loader.exec_module(skips)

ROOM = 'crates/wasmkeep-server/tests/room.rs'
WORKFLOW = '''name: CI
on: push
jobs:
  # cargo nextest run: only a comment
  fmt:
    steps:
      - run: cargo fmt
  shards:
    steps:
      - run: ./scripts/skips-here.sh shards
      - run: cargo nextest run
      - with:
          name: skips-shards
  languages:
    env:
      WASMKEEP_REQUIRE_LANGS: "1"
    steps:
      - run: ./scripts/skips-here.sh languages
      - name: rooms
        run: cargo nextest run -p wasmkeep-server --test room --locked
      - with:
          name: skips-languages
  full-suite:
    needs:
      - fmt
      - shards
      - languages
'''
LINE = 'cargo nextest run -p wasmkeep-server --test room --locked'
FILES = {
    ROOM: '#[test]\nfn a_room() {\n    let Some(wasm) = skips::built(&path) else { return; };\n}\n',
    'scripts/skips.txt': '# lines\n',
    '.github/workflows/ci.yml': WORKFLOW,
}


class Skips(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for path, text in FILES.items():
            self.write(path, text)

    def write(self, path, text):
        (self.root / path).parent.mkdir(parents=True, exist_ok=True)
        (self.root / path).write_text(text, encoding='utf-8')

    def reading(self, *expected):
        found = skips.by_reading(self.root)
        self.assertEqual(len(found), len(expected), found)
        for problem, part in zip(found, expected):
            self.assertIn(part, problem)

    def ran(self, *files, listed=''):
        self.write('scripts/skips.txt', listed)
        for i, lines in enumerate(files):
            self.write(f'ran/skips-{i}/{i}.tsv', ''.join('\t'.join(line) + '\n' for line in lines))
        return skips.as_ran(self.root, self.root / 'ran')

    # ---- by reading

    def test_the_helper_passes(self):
        self.reading()

    def test_a_test_that_says_it_itself(self):
        for said in ('eprintln!("{x} not built; skipping");', 'println!("SKIPPED: no server");',
                     'eprintln!(\n    concat!("through a pooler: skipped (", $why));', 'eprintln!("URL is not set: skipped");'):
            self.write(ROOM, f'#[test]\nfn a() {{\n    {said}\n}}\n')
            self.reading('room.rs:3: leaves a test out where nobody sees it')

    def test_a_variable_read_beside_the_helper(self):
        self.write(ROOM, 'let Ok(url) = std::env::var("WASMKEEP_TEST_URL") else { return };\n')
        self.reading('room.rs:1: WASMKEEP_TEST_URL')

    def test_a_variable_without_which_the_test_fails(self):
        self.write(ROOM, 'let url = std::env::var("WASMKEEP_TEST_URL").unwrap();\n')
        self.reading()

    def test_an_ignored_test_needs_a_line(self):
        self.write(ROOM, '#[tokio::test]\n#[ignore = "slow: \\"very\\""]\nasync fn slow() {}\n')
        self.reading('slow is ignored')
        self.write('scripts/skips.txt', 'ignored wasmkeep-server::room slow by hand\n')
        self.reading()

    def test_a_flaky_test_has_its_issue(self):
        self.write(ROOM, '#[test]\n#[ignore = "flaky: #12"]\nfn slow() {}\n')
        self.reading()

    def test_a_line_for_a_test_that_is_not_ignored(self):
        self.write('scripts/skips.txt', 'ignored wasmkeep-server::room a_room by hand\n')
        self.reading('nothing needs this line')

    def test_a_line_without_a_reason(self):
        self.write('scripts/skips.txt', 'never wasmkeep-server::room a_room\n')
        self.reading('skips.txt:1')

    def test_a_job_that_keeps_no_list(self):
        self.write('.github/workflows/ci.yml', WORKFLOW.replace('          name: skips-shards\n', ''))
        self.reading('the job shards runs tests and keeps no list')

    def only(self, line, *expected, more=''):
        """The languages job with this line in the place of its own."""
        self.write('.github/workflows/ci.yml', WORKFLOW.replace(LINE, line + more))
        self.reading(*expected)

    def test_a_component_that_no_job_builds_for_the_test(self):
        # As it was: a new file of tests beside the one that the job names.
        test = '#[test]\nfn b() {\n    asks();\n}\n#[test]\nfn c() {\n    say("asks"); // asks\n}\nfn asks() {\n    skips::is_built(&wasm);\n}\n'
        self.write('crates/wasmkeep-server/tests/room/rooms.rs', test)
        self.write('crates/wasmkeep-server/tests/room/groups.rs', test)
        self.only(LINE + " -E 'test(=a_room) | test(/^rooms::/)'", 'groups.rs: b needs a component')
        self.only(LINE + " -E 'test(=a_room) | test(/^(rooms|groups)::/)'")
        self.only(LINE + " -E 'not test(groups)'", 'groups.rs: b needs a component')
        self.only(LINE + " -E '!test(nothing) & binary(=room)'")
        self.only(LINE)
        # Another package, another binary, only at night, only the ignored ones.
        for line in (LINE.replace('server', 'cli'), LINE.replace('room', 'chat'), LINE + ' --run-ignored only'):
            self.only(line, *['needs a component'] * 3)
        self.only(LINE, *['needs a component'] * 3, more='\n        if: ${{ github.event_name == \'schedule\' }}')

    def test_tests_that_a_macro_makes(self):
        self.write(ROOM, 'fn built() {\n    skips::built(&wasm)\n}\nmacro_rules! each {\n    ($n:ident) => {};\n}\n')
        self.only(LINE)
        self.only(LINE.replace('room', 'chat'), 'room.rs: * needs a component')

    def test_a_filter_that_it_cannot_read(self):
        with self.assertRaises(ValueError):
            self.only(LINE + " -E 'deps(wasmkeep-server)'")

    def test_a_job_that_the_full_suite_does_not_wait_for(self):
        self.write('.github/workflows/ci.yml', WORKFLOW.replace('      - shards\n', ''))
        self.reading('does not wait for it')

    # ---- as it ran

    A = ('1/7', 'server::room', 'a_room', 'missing', 'the room, built')
    THERE = ('2/9', 'server::room', 'a_room', 'there', 'the room, built')

    def test_whole_in_one_job(self):
        problems, summary = self.ran([self.A], [self.THERE])
        self.assertEqual(problems, [])
        self.assertIn('1 tests', summary[0])

    def test_whole_in_none(self):
        problems, summary = self.ran([self.A], [self.A])
        self.assertIn('0 tests', summary[0])
        self.assertEqual(problems, ['server::room a_room: passed in every job, and in none it had the room, built'])

    def test_each_part_somewhere_is_not_whole(self):
        server = ('2/9', 'server::room', 'a_room', 'missing', 'A_URL')
        url = ('1/7', 'server::room', 'a_room', 'there', 'A_URL')
        problems, _ = self.ran([url, self.A], [self.THERE, server])
        self.assertEqual(len(problems), 1, problems)

    def test_the_same_process_number_in_two_jobs(self):
        again = ('1/7', *self.THERE[1:])
        self.assertEqual(self.ran([self.A], [again])[0], [])

    def test_a_line_with_its_reason(self):
        problems, summary = self.ran([self.A], listed='never server::room a_* by hand\n')
        self.assertEqual(problems, [])
        self.assertEqual(summary[-1], '- server::room: by hand: `a_room`')

    def test_a_line_that_nothing_needs(self):
        problems, _ = self.ran([self.THERE], listed='never server::room a_* by hand\n')
        self.assertIn('nothing needs this line', problems[0])

    def test_no_list_at_all(self):
        self.assertIn('no list', self.ran()[0][0])
        self.assertIn('all empty', self.ran([])[0][0])

    def test_the_file_of_a_job(self):
        env = {**os.environ, 'RUNNER_TEMP': str(self.root), 'GITHUB_ENV': str(self.root / 'env')}
        subprocess.run([SCRIPT.parent / 'skips-here.sh', 'x86-1'], env=env, check=True)
        file = self.root / 'skips/x86-1.tsv'
        self.assertEqual(file.read_text(), '')
        self.assertEqual((self.root / 'env').read_text(), f'WASMKEEP_SKIPS={file}\n')


if __name__ == '__main__':
    unittest.main()
