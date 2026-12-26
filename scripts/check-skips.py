"""No test passes without having done its work, or scripts/skips.txt says why.

A test that needs a component built before, a server or a program leaves itself,
or a part, out when it is not there, and passes. nextest hides what a passed test
prints, so nobody sees it. In CI such a test writes a line to the file that
WASMKEEP_SKIPS names (crates/wasmkeep-server/tests/support/skips.rs), and each job
keeps its file as an artifact.

    check-skips.py            the tests and the workflow, by reading: a test leaves
                              itself out through that helper only, each job of
                              ci.yml that runs tests keeps its file, and every
                              ignored test is in scripts/skips.txt
    check-skips.py --ran DIR  the files of a full run, in DIR: every test ran whole
                              in one job at least, or is in scripts/skips.txt

A line of skips.txt that nothing needs any more fails too.
"""
import collections
import fnmatch
import os
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
HELPER = 'crates/wasmkeep-server/tests/support/skips.rs'
# How a test said that it left itself out, before the helper.
SAID = re.compile(r'e?println!\(\s*(?:concat!\(\s*)?"[^"]*(?:\bskipp|SKIPPED|NOT RUN|not built|is not set|not set;)[^"]*"')
READ = re.compile(r'env::var(?:_os)?\(\s*"(WASMKEEP_(?:TEST|REQUIRE)_\w+)"\s*\)(\s*\.unwrap\(\))?')
IGNORED = re.compile(r'#\[ignore(?:\s*=\s*"((?:[^"\\]|\\.)*)")?\s*\](?:\s*#\[[^\]]*\])*\s*(?:pub\s+)?(?:async\s+)?fn\s+(\w+)')
# Read by hand, and no reason to leave a test out: the file, and what it reads.
BY_HAND = {
    'crates/wasmkeep-server/tests/support/guests.rs': 'where the guests are that CI built before; without it the test builds its own',
    'crates/wasmkeep-server/tests/support/prebuilt.rs': 'the same',
    'crates/wasmkeep-server/tests/support/namespace.rs': 'in CI the test fails without a namespace',
    'crates/wasmkeep-storage/tests/storage.rs': 'SQLite as published: the job "SQLite as published" counts them, and the shards run them',
    'crates/wasmkeep-storage/tests/sqlite_stops.rs': 'the same',
    'crates/wasmkeep-storage/src/db.rs': 'the same',
    'crates/wasmkeep-cli/tests/soak.rs': 'by hand (bench/soak.sh); it panics without its bucket',
}
KNOBS = {'WASMKEEP_TEST_POSTGRES_POOLER', 'WASMKEEP_TEST_OWED_ACTORS', 'WASMKEEP_TEST_EVERY_REQUEST'}
RUNS = re.compile(r'cargo nextest run|-suites\.sh|check\.sh --connect')
# Jobs that run tests and keep no file.
NO_FILE = {
    'sqlite': 'the storage tests, which need nothing: it counts what SQLite as published leaves out',
    'ltx': 'one test, which reads and writes files of its own',
    'test-macos': 'no part of the full suite',
}


def listed(text):
    """The lines of skips.txt: (line, kind, binary, test, why), and what is wrong."""
    lines, problems = [], []
    for number, line in enumerate(text.split('\n'), 1):
        fields = line.split(maxsplit=3)
        if not fields or line.startswith('#'):
            continue
        if len(fields) < 4 or fields[0] not in ('never', 'ignored'):
            problems.append(f'scripts/skips.txt:{number}: not `never|ignored <binary> <test> <why>`')
        else:
            lines.append((number, *fields))
    return lines, problems


def named(lines, kind, binary, test):
    """The numbers of the lines that name this test."""
    return [n for n, k, b, t, _ in lines if k == kind and b == binary and fnmatch.fnmatchcase(test, t)]


def stale(lines, kind, used):
    return [f'scripts/skips.txt:{n}: {b} {t}: nothing needs this line any more: take it away'
            for n, k, b, t, _ in lines if k == kind and n not in used]


def test_code(root):
    """The test code of the workspace: (path, binary as nextest names it, text)."""
    for path in sorted((root / 'crates').rglob('*.rs')):
        parts = path.relative_to(root).parts
        if 'target' in parts or 'guests' in parts or 'benches' in parts:
            continue
        crate = parts[1]
        if parts[2] == 'tests':
            yield path, f'{crate}::{path.stem if len(parts) == 4 else parts[3]}', path.read_text(encoding='utf-8')
        elif parts[2] == 'src':
            text = path.read_text(encoding='utf-8')
            if '#[test]' in text or '::test' in text or 'tests' in path.stem or 'tests' in parts:
                yield path, crate, text


def jobs(text):
    """The jobs of a workflow, by name, each with its text less the comments."""
    found, name = collections.OrderedDict(), None
    for line in text[text.index('\njobs:\n'):].split('\n'):
        start = re.fullmatch(r'  ([a-z0-9-]+):', line)
        if start:
            name = start[1]
        if name and not line.lstrip().startswith('#'):
            found[name] = found.get(name, '') + line + '\n'
    return found


def by_reading(root):
    lines, problems = listed((root / 'scripts/skips.txt').read_text(encoding='utf-8'))
    used = set()
    for path, binary, text in test_code(root):
        shown = str(path.relative_to(root))
        for why, test in IGNORED.findall(text):
            numbers = named(lines, 'ignored', binary, test)
            used.update(numbers)
            # A flaky test in quarantine has its issue.
            if not numbers and not re.match(r'flaky: #\d+', why):
                problems.append(f'{shown}: {test} is ignored: say in scripts/skips.txt who runs it, and when')
        if shown == HELPER or shown in BY_HAND:
            continue
        for found in SAID.finditer(text):
            line = text.count('\n', 0, found.start()) + 1
            problems.append(f'{shown}:{line}: leaves a test out where nobody sees it: use {HELPER}')
        for found in READ.finditer(text):
            # `.unwrap()`: the test fails without it.
            if found[1] not in KNOBS and not found[2]:
                line = text.count('\n', 0, found.start()) + 1
                problems.append(f'{shown}:{line}: {found[1]}: read it with {HELPER}')
    problems += stale(lines, 'ignored', used)
    every = jobs((root / '.github/workflows/ci.yml').read_text(encoding='utf-8'))
    for name, text in every.items():
        # A pull request runs no full suite.
        if not RUNS.search(text) or name in NO_FILE:
            continue
        if 'scripts/skips-here.sh' not in text or 'name: skips-' not in text:
            problems.append(f'ci.yml: the job {name} runs tests and keeps no list of what they left out')
        if name not in re.findall(r'^      - ([a-z0-9-]+)$', every.get('full-suite', ''), re.M):
            problems.append(f'ci.yml: the job {name} runs tests, and "full suite" does not wait for it')
    return problems


def as_ran(root, directory):
    """What no job ran whole, and a table of what scripts/skips.txt allows."""
    lines, problems = listed((root / 'scripts/skips.txt').read_text(encoding='utf-8'))
    if problems:
        return problems, []
    files = sorted(pathlib.Path(directory).rglob('*.tsv'))
    if not files:
        return [f'no list in {directory}'], []
    # By test, what each of its processes missed.
    tests = collections.defaultdict(lambda: collections.defaultdict(set))
    for file in files:
        for line in file.read_text(encoding='utf-8').splitlines():
            process, binary, test, state, what = line.split('\t', 4)
            missed = tests[binary, test][file.name, process]
            if state == 'missing':
                missed.add(what)
    if not tests:
        return [f'{len(files)} lists in {directory}, all empty: does a job set WASMKEEP_SKIPS?'], []
    used, allowed = set(), []
    for (binary, test), processes in sorted(tests.items()):
        if any(not missed for missed in processes.values()):
            continue
        # The nearest to whole: what one run still missed.
        fewest = min(processes.values(), key=lambda m: (len(m), sorted(m)))
        what = '; '.join(sorted(fewest))
        numbers = named(lines, 'never', binary, test)
        used.update(numbers)
        if numbers:
            allowed.append((binary, test, next(w for n, *_, w in lines if n == numbers[0])))
        else:
            problems.append(f'{binary} {test}: passed in every job, and in none it had {what}')
    whole = len(tests) - len(allowed) - len(problems)
    problems += stale(lines, 'never', used)
    summary = [f'### {whole} tests that need something ran whole in one job at least',
               f'{len(allowed)} did not, for the reason in `scripts/skips.txt`:', '']
    for (binary, why), names in sorted(group(allowed).items()):
        summary.append(f'- {binary}: {why}: {", ".join(f"`{n}`" for n in names)}')
    return problems, summary


def group(allowed):
    by = collections.defaultdict(list)
    for binary, test, why in allowed:
        by[binary, why].append(test)
    return by


def main():
    if sys.argv[1:2] == ['--ran'] and len(sys.argv) == 3:
        problems, summary = as_ran(ROOT, sys.argv[2])
        print('\n'.join(summary))
        if summary and os.environ.get('GITHUB_STEP_SUMMARY'):
            with open(os.environ['GITHUB_STEP_SUMMARY'], 'a', encoding='utf-8') as f:
                f.write('\n'.join(summary) + '\n')
    elif len(sys.argv) == 1:
        problems = by_reading(ROOT)
    else:
        sys.exit(__doc__)
    for problem in problems:
        print(f'::error::{problem}' if os.environ.get('GITHUB_ACTIONS') else problem, file=sys.stderr)
    if problems:
        sys.exit(1)
    print('No test leaves itself out unseen.')


if __name__ == '__main__':
    main()
