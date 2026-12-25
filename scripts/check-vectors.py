"""Every supported SDK reads every shared vector file, or sdks/gaps.txt says why not.

A vector file (crates/wasmkeep-sdk/src/**/*-vectors.txt) fixes bytes, decisions
or texts that are the same in every SDK. An SDK whose tests do not read one can
drift from the others and nothing says so.

An SDK reads a file when its tests, comments aside, name it whole
(`shard/wire-vectors.txt`), or name it in a call of a helper that reads one
directory (`vectors("wire")` beside `.../src/shard/`; for Go, anywhere in the
package). So a new helper needs a name in HELPERS.

A file that is not read fails, and so does a line of sdks/gaps.txt for a file
that is read, or that is gone, and a gap without an issue.
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SOURCE = 'crates/wasmkeep-sdk/src'
# Where the tests of each supported SDK are. Zig's vectors are read by C's
# tests, whose code it wraps.
TESTS = {
    'rust': (SOURCE, '*.rs'),
    'typescript': ('sdks/typescript/test', '*.ts'),
    'go': ('sdks/go', '*_test.go'),
    'python': ('sdks/python/test', '*.py'),
    'c': ('sdks/c/test', '*.c'),
}
HELPERS = 'vectors|lines|withTexts'
COMMENT = {'python': '#'}


def code(text, language):
    """The lines that are not only a comment."""
    marks = COMMENT.get(language) or ('//', '*', '/*')
    return '\n'.join(line for line in text.split('\n') if not line.lstrip().startswith(marks))


def reads(root, language, files):
    """The files of `files` that the language's tests read."""
    where, pattern = TESTS[language]
    # By the group that shares its helpers: a Go package, or a file.
    groups = {}
    for path in sorted((root / where).rglob(pattern)):
        if 'node_modules' in path.parts:
            continue
        text = code(path.read_text(encoding='utf-8'), language)
        group = path.parent if language == 'go' else path
        groups[group] = groups.get(group, '') + text + '\n'
    found = set()
    for group, text in groups.items():
        directories = set(re.findall(SOURCE + r'/([a-z]+)/', text))
        named = set(re.findall(rf'\b(?:{HELPERS})\((?:t, )?["\']([a-z0-9-]+?)(?:-vectors\.txt)?["\']\)', text))
        for file in files:
            directory, _, name = file.rpartition('/')
            if language == 'rust':
                # Beside its own test: include_str! of the bare name.
                beside = root / SOURCE / directory
                if f'include_str!("{name}-vectors.txt")' in text and beside in (group.parent, group.with_suffix('')):
                    found.add(file)
            elif re.search(rf'(?<![a-z0-9-]){re.escape(file)}-vectors\.txt', text):
                found.add(file)
            elif directory in directories and name in named:
                found.add(file)
    return found


def gaps(text):
    """The gaps by name (reason, what) and the exceptions (gap, language, file)."""
    names, exceptions, problems = {}, [], []
    for number, line in enumerate(text.split('\n'), 1):
        fields = line.split()
        if not fields or line.startswith('#'):
            continue
        if fields[0] == 'gap' and len(fields) > 3:
            names[fields[1]] = (fields[2], ' '.join(fields[3:]))
            if not re.fullmatch(r'#[1-9][0-9]*|not-planned', fields[2]):
                problems.append(f'sdks/gaps.txt:{number}: gap {fields[1]} needs an open issue: "{" ".join(fields[3:])}"')
        elif fields[0] == 'vectors' and len(fields) > 3:
            for language in fields[2].split(','):
                exceptions += [(fields[1], language, file) for file in fields[3:]]
        else:
            problems.append(f'sdks/gaps.txt:{number}: not a gap or vectors line')
    return names, exceptions, problems


def check(root):
    """What is wrong, one line each."""
    source = root / SOURCE
    files = {str(p.relative_to(source))[:-len('-vectors.txt')] for p in source.rglob('*-vectors.txt')}
    if not files:
        return [f'no vector file in {SOURCE}']
    names, exceptions, problems = gaps((root / 'sdks/gaps.txt').read_text(encoding='utf-8'))
    excused = {}
    for gap, language, file in exceptions:
        if gap not in names:
            problems.append(f'sdks/gaps.txt: no gap is named {gap}')
        if language not in TESTS or language == 'rust':
            problems.append(f'sdks/gaps.txt: {language} is not an SDK that can have a gap')
        if file not in files:
            problems.append(f'sdks/gaps.txt: there is no {file}-vectors.txt')
        excused.setdefault(language, set()).add(file)
    for language in TESTS:
        read = reads(root, language, files)
        excuse = excused.get(language, set())
        for file in sorted(files - read - excuse):
            problems.append(f'{language} does not read {file}-vectors.txt: read it in its tests, or name an issue in sdks/gaps.txt')
        for file in sorted(read & excuse):
            problems.append(f'{language} reads {file}-vectors.txt: take it out of sdks/gaps.txt')
    return problems


def main():
    problems = check(ROOT)
    for problem in problems:
        print(problem, file=sys.stderr)
    if problems:
        sys.exit(1)
    print('Every supported SDK reads the shared vector files, but for the gaps in sdks/gaps.txt.')


if __name__ == '__main__':
    main()
