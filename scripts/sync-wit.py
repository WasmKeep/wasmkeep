#!/usr/bin/env python3
"""Sync packaged WIT from its canonical tree, or check it without writing.

Repository development only: packages keep shipping their own WIT files.
"""
import argparse
from pathlib import Path
import shutil
import sys

ROOT = Path(__file__).resolve().parent.parent
SOURCE = Path('crates/wasmkeep-wit/wit')
COPIES = {
    'rust': Path('crates/wasmkeep-sdk/wit'),
    'typescript': Path('sdks/typescript/wit'),
    'go': Path('sdks/go/wit'),
    'python': Path('sdks/python/wasmkeep/wit'),
}
# Go's one additional world, formerly written by scripts/generate.sh.
TINYGO = b'''package wasmkeep:actor@0.2.0;

/// The actor world plus what TinyGo's runtime imports.
world actor-tinygo {
    include actor;
    import wasi:filesystem/types@0.2.12;
    import wasi:filesystem/preopens@0.2.12;
}

/// The front's world plus the same.
world front-tinygo {
    include front;
    import wasi:filesystem/types@0.2.12;
    import wasi:filesystem/preopens@0.2.12;
}
'''


def read_tree(path):
    """Keep directories too, so even an extra empty directory is drift."""
    if path.is_symlink() or not path.is_dir():
        raise ValueError(f'{path}: missing directory or not a regular directory')
    entries = {}
    for entry in sorted(path.rglob('*')):
        relative = entry.relative_to(path).as_posix()
        if entry.is_symlink():
            raise ValueError(f'{entry}: symbolic links are not packaged WIT copies')
        if entry.is_dir():
            entries[relative] = None
        elif entry.is_file():
            entries[relative] = entry.read_bytes()
        else:
            raise ValueError(f'{entry}: not a regular file or directory')
    return entries


def differences(path, expected):
    try:
        actual = read_tree(path)
    except ValueError as error:
        return [str(error)]
    problems = []
    for name in sorted(expected.keys() | actual.keys()):
        if name not in actual:
            reason = 'missing'
        elif name not in expected:
            reason = 'extra'
        elif actual[name] != expected[name]:
            reason = 'changed or wrong file type'
        else:
            continue
        problems.append(f'{path / name}: {reason}')
    return problems


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true', help='fail on drift; never write')
    parser.add_argument('--sdk', choices=COPIES, help='sync/check just this SDK (default: all)')
    args = parser.parse_args()
    try:
        source = read_tree(ROOT / SOURCE)
        if source.get('actor.wit') is None or 'deps' not in source or source['deps'] is not None:
            raise ValueError(f'{SOURCE}: expected actor.wit and deps directory')
        if 'tinygo.wit' in source:
            raise ValueError(f'{SOURCE}/tinygo.wit conflicts with the Go overlay')
        problems = []
        for sdk in ([args.sdk] if args.sdk else COPIES):
            path = ROOT / COPIES[sdk]
            expected = dict(source)
            if sdk == 'go':
                expected['tinygo.wit'] = TINYGO
            drift = differences(path, expected)
            if args.check:
                problems.extend(drift)
            elif drift:
                if path.is_symlink() or path.is_file():
                    path.unlink()
                elif path.exists():
                    shutil.rmtree(path)
                shutil.copytree(ROOT / SOURCE, path)
                if sdk == 'go':
                    (path / 'tinygo.wit').write_bytes(TINYGO)
        if problems:
            print('\n'.join(problems), file=sys.stderr)
            print('Run python3 scripts/sync-wit.py to sync the packaged copies.', file=sys.stderr)
            return 1
    except (OSError, ValueError) as error:
        print(error, file=sys.stderr)
        return 1
    print('WIT copies match the canonical source.' if args.check else 'WIT copies synchronized.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
