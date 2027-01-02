"""The commands and the code a newcomer meets are the tested ones, everywhere.

README.md repeats blocks of docs/start/quickstart.md, which
scripts/tutorials/quickstart.sh runs every night. A block marked
`<!-- test: ID -->` in the README must be that page's, to the letter. The
code in TypeScript is in sdks/typescript/test/fixtures, which the SDK's type
check reads.
"""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parent.parent
BLOCK = re.compile(r'<!-- test: ([a-z0-9-]+) -->\n```[a-z]+\n(.*?)\n```\n', re.S)
# A file's name alone on its line, over the file's text or a part of it.
NAMED = re.compile(r'^\*\*`([^`\n]+)`\*\*\n\n(?:<!-- test: [a-z0-9-]+ -->\n)?```[a-z]+\n(.*?\n)```$', re.S | re.M)
PAGES = ['docs/start/quickstart.md', 'docs/start/install.md', 'docs/start/kill-a-node.md']


def blocks(path):
    return dict(BLOCK.findall((ROOT / path).read_text()))


class ReadmeCommands(unittest.TestCase):
    def test_the_readme_repeats_the_tested_page(self):
        page = blocks('docs/start/quickstart.md')
        readme = blocks('README.md')
        del readme['room']  # no command: the next test
        self.assertLessEqual({'install-script', 'new-typescript', 'dev', 'try'}, set(readme))
        for name, text in readme.items():
            self.assertIn(name, page)
            self.assertEqual(text, page[name], f'README.md, block {name}: not the one that is tested')

    def test_the_code_is_the_file_that_is_checked(self):
        code = (ROOT / 'sdks/typescript/test/fixtures/readme-room.ts').read_text()
        self.assertIn(f'<!-- test: room -->\n```ts\n{code}```\n', (ROOT / 'README.md').read_text())

    def test_the_code_in_the_docs_is_the_file_that_is_checked(self):
        for page, name in (('overview', 'readme-room'), ('build/concepts', 'concepts-show'),
                           ('build/concepts', 'concepts-reminder'), ('build/concepts', 'concepts-front')):
            code = (ROOT / f'sdks/typescript/test/fixtures/{name}.ts').read_text()
            self.assertIn(f'```ts\n{code}```\n', (ROOT / f'docs/{page}.md').read_text(), f'{page}: not {name}.ts')

    def test_the_code_of_the_react_page_is_the_apps(self):
        named = NAMED.findall((ROOT / 'docs/build/react.md').read_text())
        self.assertGreater(len(named), 5)
        for name, code in named:
            app = (ROOT / 'examples/react-todos' / name).read_text()
            self.assertIn('\n' + code, '\n' + app, f'docs/build/react.md: not the lines of {name}')

    def test_a_file_is_shown_as_a_file(self):
        # Written by `cat > FILE <<END`, its text has a shell's colours.
        for page in [ROOT / 'README.md', *(ROOT / 'docs').rglob('*.md'), *(ROOT / 'examples').glob('*/README.md')]:
            if {'adr', 'changelog'} & set(page.parts):
                continue
            self.assertNotRegex(page.read_text(), r'(?m)^cat *>+ *\S+ *<<', f'{page}: put the name over a block instead')

    def test_the_code_and_the_commands_come_first(self):
        lines = (ROOT / 'README.md').read_text().splitlines()
        self.assertLess(lines.index('```ts'), 40, 'the first code is below the first screen')
        self.assertLess(lines.index('```bash'), 120, 'the first command comes too late')

    def test_every_block_of_the_pages_is_run(self):
        script = (ROOT / 'scripts/tutorials/quickstart.sh').read_text()
        # The languages' blocks and the store's are chosen by a variable.
        by_variable = {'new-rust', 'new-typescript', 'change-rust', 'change-typescript', 'moto-uvx', 'moto-pip', 'dev'}
        for page in PAGES:
            for name in set(blocks(page)) - by_variable:
                self.assertRegex(script, rf'\b(run|write) {name}\b')


if __name__ == '__main__':
    unittest.main()
