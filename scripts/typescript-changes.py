#!/usr/bin/env python3
"""Describe TypeScript lockfile changes; never select or relax a validation gate."""
import argparse
import json
import os
from pathlib import Path
import stat
import subprocess
import sys

LOCK = 'sdks/typescript/package-lock.json'


class Unsupported(ValueError):
    pass


def git(*args):
    return subprocess.check_output(['git', *args], stderr=subprocess.PIPE)


def paths(raw):
    return sorted({os.fsdecode(p) for p in raw.split(b'\0') if p})


def commit(ref):
    return git('rev-parse', '--verify', '--end-of-options', ref+'^{commit}').decode().strip()


def lock_blob(revision):
    if revision == 'worktree':
        path = Path(LOCK)
        if not stat.S_ISREG(path.lstat().st_mode):
            raise Unsupported('worktree lockfile is not a regular file')
        return path.read_bytes()
    if revision == 'index':
        rows = git('ls-files', '--stage', '-z', '--', LOCK).split(b'\0')
        entries = [r.split(b'\t', 1)[0].split() for r in rows if r]
        if len(entries) != 1 or entries[0][0] not in (b'100644', b'100755') or entries[0][2] != b'0':
            raise Unsupported('index lockfile is missing, conflicted or not a regular file')
        return git('cat-file', 'blob', entries[0][1].decode())
    rows = git('ls-tree', '-z', revision, '--', LOCK).split(b'\0')
    entries = [r.split(b'\t', 1)[0].split() for r in rows if r]
    if len(entries) != 1 or entries[0][0] not in (b'100644', b'100755'):
        raise Unsupported('commit lockfile is missing or not a regular file')
    return git('cat-file', 'blob', entries[0][2].decode())


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise Unsupported('duplicate JSON key: '+key)
        result[key] = value
    return result


def lockfile(raw):
    data = json.loads(raw, object_pairs_hook=unique_object)
    if not isinstance(data, dict) or data.get('lockfileVersion') != 3:
        raise Unsupported('only npm lockfile version 3 is described')
    packages = data.get('packages')
    if not isinstance(packages, dict) or '' not in packages:
        raise Unsupported('missing packages object or root package')
    if any(not isinstance(value, dict) for value in packages.values()):
        raise Unsupported('package records must be objects')
    if any(key and not key.startswith('node_modules/') for key in packages):
        raise Unsupported('workspace or unfamiliar package path')
    return data


def coverage(path):
    name = path.rsplit('node_modules/', 1)[-1]
    if (name in ('typescript', 'esbuild') or name.startswith((
            '@bytecodealliance/', '@esbuild/', '@andreiltd/componentize-qjs',
            'componentize-qjs', 'quickjs', 'starlingmonkey'))):
        return 'compiler_or_engine'
    # A transitive package is not presumed harmless from its name or semver.
    return 'unclassified'


def dependency_delta(before, after, layer):
    changes = []
    old, new = before['packages'], after['packages']
    for name in sorted((old.keys() | new.keys()) - {''}):
        a, b = old.get(name), new.get(name)
        if a == b:
            continue
        fields = sorted(k for k in (a or {}).keys() | (b or {}).keys()
                        if (a or {}).get(k) != (b or {}).get(k)
                        or (k in (a or {})) != (k in (b or {})))
        changes.append({'layer': layer, 'package': name,
                        'kind': 'added' if a is None else 'removed' if b is None else 'changed',
                        'before_version': (a or {}).get('version'),
                        'after_version': (b or {}).get('version'),
                        'fields': fields, 'coverage': coverage(name)})
    return changes


def classify(base_ref, head_ref):
    head = commit(head_ref or 'HEAD')
    requested_base = commit(base_ref)
    base = git('merge-base', requested_base, head).decode().strip()
    committed = paths(git('diff', '--name-only', '--no-renames', '-z', base, head, '--'))
    # Include reverted paths too: a mixed branch is not promoted by its net diff.
    history = paths(git('log', '--format=', '--name-only', '--no-renames', '-z', base+'..'+head, '--'))
    layers = {'committed': sorted(set(committed) | set(history))}
    snapshots = [('committed', head)]
    if head_ref is None:
        layers['index'] = paths(git('diff', '--cached', '--name-only', '--no-renames', '-z', head, '--'))
        layers['worktree'] = paths(git('diff', '--name-only', '--no-renames', '-z', '--'))
        layers['untracked'] = paths(git('ls-files', '--others', '--exclude-standard', '-z'))
        snapshots += [('index', 'index'), ('worktree', 'worktree')]
    changed = sorted({p for group in layers.values() for p in group})
    report = {'base': base, 'requested_base': requested_base, 'head': head,
              'includes_worktree': head_ref is None, 'changed_paths': changed,
              'layers': layers, 'route': 'broad', 'reduced_route_established': False,
              'classification': 'no_changes' if not changed else
                  'lockfile_only' if changed == [LOCK] else 'mixed_changes',
              'dependency_changes': [], 'metadata_changes': [],
              'reasons': ['Coverage equivalence and routing adoption are not established.'],
              'delta_scope': 'base-to-head, then index and worktree; intermediate commit deltas are not certified'}
    if LOCK not in changed:
        return report
    try:
        before = lockfile(lock_blob(base))
        for layer, revision in snapshots:
            after = lockfile(lock_blob(revision))
            report['dependency_changes'] += dependency_delta(before, after, layer)
            a = {k: v for k, v in before.items() if k != 'packages'}
            b = {k: v for k, v in after.items() if k != 'packages'}
            if a != b or before['packages'][''] != after['packages']['']:
                report['metadata_changes'].append(layer)
            before = after
    except (Unsupported, ValueError, OSError) as error:
        report['classification'] = 'unsupported_lockfile'
        report['reasons'].append(str(error))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base', default='origin/main', help='merge-base reference (default: origin/main)')
    parser.add_argument('--head', help='explicit committed head; omit to include index, worktree and untracked files')
    args = parser.parse_args()
    try:
        root = git('rev-parse', '--show-toplevel').decode().strip()
        os.chdir(root)
        print(json.dumps(classify(args.base, args.head), indent=2, sort_keys=True))
    except (OSError, subprocess.CalledProcessError) as error:
        print(f'cannot classify changes: {error}', file=sys.stderr)
        return 2
    return 0


if __name__ == '__main__':
    sys.exit(main())
