"""Tests for scripts/test-guests.py and scripts/job-times.py."""
import importlib.util
from pathlib import Path
import re
import tempfile
import unittest

HERE = Path(__file__).resolve().parent


def load(name):
    spec = importlib.util.spec_from_file_location(name.replace('-', '_'), HERE / f'{name}.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


guests, times = load('test-guests'), load('job-times')


class Guests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for crate in ('examples/counter', 'examples/jobs/kv', 'examples/jobs/queue', 'examples/jobs/app',
                      'crates/wasmkeep-server/tests/guests/pg', 'crates/wasmkeep-sdk/tests/room'):
            self.write(f'{crate}/Cargo.toml', f'[package]\nname = "{crate.removeprefix("examples/").replace("/", "-")}"\n')
        self.write('crates/wasmkeep-server/tests/a.rs', 'guests::build_guest(\n    "tests/guests/pg",\n    "pg",\n);\n'
                   'guests::build_guest("../wasmkeep-sdk/tests/room", "room")')
        self.write('crates/wasmkeep-cli/tests/b.rs', 'prebuilt::guest("examples/counter", "counter");\n'
                   'let dir = "crates/wasmkeep-server/tests/guests/pg";\n    let wasm = prebuilt::guest(dir, "pg");')
        self.write('crates/wasmkeep-server/tests/jobs.rs', 'format!("../../examples/jobs/{dir}")')
        self.write('crates/wasmkeep-server/tests/langs.rs', 'guest: ("tests/guests/pg", "pg"),')

    def write(self, path, text):
        (self.root / path).parent.mkdir(parents=True, exist_ok=True)
        (self.root / path).write_text(text)

    def names(self, *paths):
        return [name for _, name in guests.guests(self.root, paths)]

    def test_all(self):
        self.assertEqual(sorted(self.names()), ['counter', 'jobs_app', 'jobs_kv', 'jobs_queue', 'pg', 'room'])
        self.assertIn(('crates/wasmkeep-sdk/tests/room', 'room'), guests.guests(self.root))

    def test_those_of_some_files(self):
        tests = 'crates/wasmkeep-server/tests'
        self.assertEqual(self.names(f'{tests}/langs.rs'), ['pg'])
        self.assertEqual(sorted(self.names('crates/wasmkeep-cli/tests')), ['counter', 'pg'])
        self.assertEqual(sorted(self.names(f'{tests}/jobs.rs')), ['jobs_app', 'jobs_kv', 'jobs_queue'])

    def test_a_new_class_of_an_example_is_found(self):
        self.write('examples/jobs/operator/Cargo.toml', '[package]\nversion = "0.0.0"\nname = "jobs-operator"\n')
        self.assertIn(('examples/jobs/operator', 'jobs_operator'), guests.guests(self.root))

    def test_a_path_or_a_guest_that_is_not_there(self):
        with self.assertRaises(SystemExit):
            self.names('crates/wasmkeep-server/tests/gone.rs')
        self.write('crates/wasmkeep-cli/tests/c.rs', 'prebuilt::guest("examples/gone", "gone")')
        with self.assertRaises(SystemExit):
            self.names()

    def test_one_name_for_two_guests(self):
        self.write('examples/other/Cargo.toml', '')
        self.write('crates/wasmkeep-cli/tests/c.rs', 'prebuilt::guest("examples/other", "counter")')
        with self.assertRaises(SystemExit):
            self.names()

    def test_the_paths_that_the_workflow_names_are_there(self):
        text = (HERE.parent / '.github/workflows/ci.yml').read_text()
        calls = re.findall(r'--for \\\n((?:.*\\\n)*.*\n)', text)
        self.assertGreater(len(calls), 3)
        for call in calls:
            paths = []
            for word in call.replace('\\\n', ' ').split():
                braces = re.fullmatch(r'(.*)\{(.*)\}(.*)', word)
                paths += [braces[1] + part + braces[3] for part in braces[2].split(',')] if braces else [word]
            self.assertTrue(guests.guests(HERE.parent, paths), call)


WORKFLOW = '''name: CI
jobs:
  short:
    name: script tests
    timeout-minutes: 10
  shards:
    name: test shard (arm, ${{ matrix.shard }}/8)
    timeout-minutes: 60
    steps:
      - run: true
'''


def job(name, minutes, conclusion='success'):
    return {'name': name, 'conclusion': conclusion, 'started_at': '2026-12-26T01:00:00Z', 'completed_at': f'2026-12-26T01:{minutes:02}:00Z'}


class Times(unittest.TestCase):
    def test_a_job_past_two_thirds(self):
        jobs = [job('test shard (arm, 3/8)', 41), job('test shard (arm, 4/8)', 40), job('script tests', 7), job('another', 59)]
        self.assertEqual(times.near(jobs, WORKFLOW), [('script tests', 7.0, 10), ('test shard (arm, 3/8)', 41.0, 60)])

    def test_a_job_that_was_skipped_or_still_runs(self):
        running = {**job('script tests', 9), 'completed_at': None}
        self.assertEqual(times.near([job('script tests', 9, 'skipped'), running], WORKFLOW), [])

    def test_every_job_of_the_workflow_has_a_limit(self):
        text = times.WORKFLOW.read_text()
        jobs = re.findall(r'\n  [a-z0-9-]+:\n', text[text.index('\njobs:\n'):])
        self.assertEqual(len(times.limits(text)), len(jobs))


if __name__ == '__main__':
    unittest.main()
