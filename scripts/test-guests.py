"""The guest crates that the Rust tests build: `<dir from the root> <name>`, a line each.

    test-guests.py            those of every test and bench
    test-guests.py PATH...    those that these files and folders name

A test names one with `guests::build_guest("<dir from the server crate>", "<name>")`
or `prebuilt::guest("<dir from the root>", "<name>")`, written out. A test that
names the folder through `format!("examples/<example>/{class}")` gets every crate
in that example's folder: a new class needs no line here. scripts/build-test-guests.sh
builds them before the tests run; one that this list does not see is built by the
first test that asks for it.
"""
import os
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SERVER = 'crates/wasmkeep-server'
CRATES = ('crates/wasmkeep-server', 'crates/wasmkeep-cli', 'crates/wasmkeep-wit')
CALL = re.compile(r'(build_guest|prebuilt::guest)\(\s*"([^"]+)",\s*"([^"]+)"')
DIR = re.compile(r'let dir = "([^"]+)";\s*let wasm = prebuilt::guest\(dir, "([^"]+)"\)')
FIELD = re.compile(r'guest: \("([^"]+)", "([^"]+)"\)')
CLASSES = re.compile(r'examples/([a-z0-9-]+)/\{')
PACKAGE = re.compile(r'^\[package\][^\[]*?^name = "([^"]+)"', re.M)


def classes(root, example):
    """Each crate in the folder of `example`: (its folder, its component's name)."""
    for manifest in sorted((root / 'examples' / example).glob('*/Cargo.toml')):
        name = PACKAGE.search(manifest.read_text(encoding='utf-8'))
        if name is None:
            sys.exit(f'test-guests.py: no package name in {manifest.relative_to(root)}')
        yield manifest.parent.relative_to(root).as_posix(), name[1].replace('-', '_')


def sources(root, paths):
    for path in paths:
        path = root / path
        if not path.exists():
            sys.exit(f'test-guests.py: no {path.relative_to(root)}')
        for file in [path] if path.is_file() else sorted(path.rglob('*.rs')):
            if not {'target', 'guests'} & set(file.relative_to(root).parts[:-1]):
                yield file, file.read_text(encoding='utf-8')


def guests(root, paths=()):
    everything = not paths
    found = set()
    for file, text in sources(root, paths or [c + p for c in CRATES for p in ('/src', '/tests', '/benches') if (root / (c + p)).exists()]):
        for call, where, name in CALL.findall(text):
            found.add((os.path.normpath(f'{SERVER}/{where}') if call == 'build_guest' else where, name))
        found.update(DIR.findall(text))
        # A table of guests for build_guest (tests/connect_langs.rs).
        found.update((os.path.normpath(f'{SERVER}/{where}'), name) for where, name in FIELD.findall(text))
        for example in set(CLASSES.findall(text)):
            found.update(classes(root, example))
        if everything and file.name == 'workflow.rs' and file.parent.name == 'benches':
            # Named in a table there.
            found.add((f'{SERVER}/tests/guests/wf-bench', 'wf_bench'))
    names = [name for _, name in found]
    twice = sorted({n for n in names if names.count(n) > 1})
    if twice:
        sys.exit(f'test-guests.py: two guests with one name: {" ".join(twice)}')
    for where, name in sorted(found):
        if not (root / where / 'Cargo.toml').is_file():
            sys.exit(f'test-guests.py: no guest at {where} ({name})')
    return sorted(found)


if __name__ == '__main__':
    for where, name in guests(ROOT, sys.argv[1:]):
        print(where, name)
