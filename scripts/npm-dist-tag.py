#!/usr/bin/env python3
"""Chooses the npm distribution tag a release of @wasmkeep/sdk is published under.

    scripts/npm-dist-tag.py <version> [<packument.json>]

Prints the tag on stdout, and why on stderr (.github/workflows/publish.yml).
The packument is the registry's document for the package
(https://registry.npmjs.org/@wasmkeep%2fsdk); without one, the package has
no version on npm yet.

- A pre-release (1.2.3-rc.1) gets `next`.
- A stable version at least as high as every stable version on npm gets
  `latest`.
- An older line's patch (0.12.2 once 0.13.0 is out) gets `release-0.12`:
  `latest` never moves backwards. npm itself refuses to publish it without
  an explicit tag. The name does not start with a digit or a `v`, which npm
  could read as a version range.

Only `versions` counts, not `dist-tags.latest`: a tag can be moved by hand,
the versions published cannot.
"""
import json
import re
import sys

VERSION = re.compile(r'^(\d+)\.(\d+)\.(\d+)(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$')


def parse(version):
    m = VERSION.match(version)
    if not m:
        return None
    return (int(m[1]), int(m[2]), int(m[3])), m[4] is not None


def choose(version, published):
    """The tag for `version`, given the versions npm has, and the reason."""
    parsed = parse(version)
    if parsed is None:
        raise ValueError(f"'{version}' is not a version")
    numbers, pre = parsed
    if pre:
        return 'next', f'{version} is a pre-release'
    stable = [p[0] for p in map(parse, published) if p is not None and not p[1]]
    if not stable:
        return 'latest', f'npm has no stable version yet: {version} becomes latest'
    highest = max(stable)
    shown = '.'.join(map(str, highest))
    if numbers >= highest:
        return 'latest', f'{version} >= {shown}, the highest stable version on npm'
    return f'release-{numbers[0]}.{numbers[1]}', \
        f'{version} < {shown}, the highest stable version on npm: latest stays on {shown}'


def main(argv):
    if len(argv) not in (2, 3):
        sys.exit(__doc__.split('\n\n')[1])
    published = []
    if len(argv) == 3:
        with open(argv[2]) as f:
            published = list(json.load(f).get('versions', {}))
    try:
        tag, why = choose(argv[1], published)
    except ValueError as e:
        sys.exit(f'::error::{e}')
    print(f'npm dist-tag {tag}: {why}', file=sys.stderr)
    print(tag)


if __name__ == '__main__':
    main(sys.argv)
