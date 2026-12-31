"""Light local Markdown link checks and changed-file publication path checks.

No site build or third-party dependencies. Remote links are not checked. Book
pages and changed Markdown files are checked locally, anchors included: a link
to `page.md#section` or `#section` must name a heading of that page (as mdBook
makes its id) or an explicit `id`.

The READMEs outside the book, and what writes the release notes, name pages by
their address on GitHub or on the documentation's site. Those are checked too,
against this checkout: a page that moved takes them along.
"""
import pathlib
import re
import runpy
import sys

root = pathlib.Path(__file__).resolve().parent.parent
scanner = runpy.run_path(str(root / 'scripts/check-benchmark-paths.py'))
errors = []
changed = {pathlib.Path(p) for p in sys.argv[1:]}
summary = root / 'docs/SUMMARY.md'
pages = {pathlib.Path('docs/SUMMARY.md')}
if summary.exists():
    pages.update(pathlib.Path('docs') / p for p in re.findall(r'\]\(([^)#]+\.md)\)', summary.read_text()))
pages.update(p for p in changed if p.suffix == '.md' and (root / p).is_file())
# The READMEs that people open on GitHub: their relative links too.
pages.update(p.relative_to(root) for p in [root / 'README.md', *root.glob('examples/README.md'), *root.glob('examples/*/README.md')] if p.is_file())
for path in sorted(changed):
    source = root / path
    if path.parts[0] not in scanner['SCOPES'] or not source.is_file():
        continue
    for n, category in scanner['problems_in'](str(path), source.read_bytes(), str(root)):
        errors.append(f'{path}:{n}: {category}; redact before publishing')
anchor_cache = {}


def anchors(page):
    """Heading ids of a Markdown page, as mdBook makes them, and explicit ids."""
    if page in anchor_cache:
        return anchor_cache[page]
    ids, seen, fence = set(), {}, False
    for line in page.read_text(errors='replace').splitlines():
        if line.lstrip().startswith(('```', '~~~')):
            fence = not fence
            continue
        if fence:
            continue
        ids.update(re.findall(r'\bid="([^"]+)"', line))
        heading = re.match(r'^#{1,6}\s+(.*?)\s*#*\s*$', line)
        if not heading:
            continue
        text = re.sub(r'\[([^\]]*)\]\([^)]*\)', r'\1', heading.group(1))
        text = re.sub(r'<[^>]+>', '', text).replace('`', '')
        slug = ''.join(
            c.lower() if c.isalnum() or c in '_-' else '-' if c.isspace() else ''
            for c in text.replace('*', '')
        )
        n = seen.get(slug, 0)
        seen[slug] = n + 1
        ids.add(slug if n == 0 else f'{slug}-{n}')
    anchor_cache[page] = ids
    return ids


for path in sorted(pages):
    source = root / path
    if not source.is_file():
        errors.append(f'{path}: missing documentation page')
        continue
    fence = False
    for n, line in enumerate(source.read_text().splitlines(), 1):
        if line.lstrip().startswith(('```', '~~~')):
            fence = not fence
            continue
        if fence:
            continue
        for target in re.findall(r'(?<!!)\[[^\]]*\]\(([^)\s]+)\)', line) + re.findall(r'<(?:a href|img src)="([^"]+)"', line):
            if re.match(r'^[a-zA-Z][a-zA-Z0-9+.-]*:', target):
                continue
            target, _, anchor = target.partition('#')
            page = source if not target else source.parent / target
            if not page.exists():
                errors.append(f'{path}:{n}: broken local link')
            elif anchor and page.suffix == '.md' and anchor not in anchors(page):
                errors.append(f'{path}:{n}: no heading "#{anchor}" in {target or path.name}')
# Not an older tag: that one keeps the pages it had.
OURS = re.compile(
    r'(?:WasmKeep/wasmkeep/blob/(?:main|@REF@)|\$\{base\})/(?P<page>[\w./-]+\.md)(?:#(?P<anchor>[\w-]+))?'
    r'|docs\.wasmkeep\.dev/(?P<site>[\w./-]+)\.html(?:#(?P<part>[\w-]+))?'
)
outside = [root / 'README.md', root / 'scripts/release-notes.sh']
for folder in ('deploy', 'examples', 'sdks'):
    outside += [
        p for p in (root / folder).rglob('README.md')
        if not {'node_modules', 'target'} & set(p.relative_to(root).parts)
    ]
for source in sorted(p for p in outside if p.is_file()):
    for n, line in enumerate(source.read_text().splitlines(), 1):
        for link in OURS.finditer(line):
            page = root / (link['page'] or f"docs/{link['site']}.md")
            anchor = link['anchor'] or link['part']
            name = page.relative_to(root)
            if not page.is_file():
                errors.append(f'{source.relative_to(root)}:{n}: no page {name}')
            elif anchor and anchor not in anchors(page):
                errors.append(f'{source.relative_to(root)}:{n}: no heading "#{anchor}" in {name}')
# Every example is on the list; a folder with nothing but build output is no example.
index = root / 'examples/README.md'
if index.is_file():
    listed = set(re.findall(r'\]\(([\w-]+)(?:/[\w/-]*)?\)', index.read_text()))
    for example in sorted(p.name for p in (root / 'examples').iterdir() if p.is_dir() and not p.name.startswith('.')):
        if example not in listed and any((root / 'examples' / example).glob('[!nt]*')):
            errors.append(f'examples/README.md: does not list {example}')
for error in errors:
    print(error, file=sys.stderr)
print(f'Light documentation checks: {len(pages)} pages, {len(errors)} problems.')
sys.exit(bool(errors))
