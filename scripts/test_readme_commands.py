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
BLOCK = re.compile(r'<!-- test: ([a-z0-9-]+) -->\n```bash\n(.*?)\n```\n', re.S)
PAGES = ['docs/start/quickstart.md', 'docs/start/install.md', 'docs/start/kill-a-node.md']


def blocks(path):
    return dict(BLOCK.findall((ROOT / path).read_text()))


class ReadmeCommands(unittest.TestCase):
    def test_the_readme_repeats_the_tested_page(self):
        page = blocks('docs/start/quickstart.md')
        readme = blocks('README.md')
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
                self.assertRegex(script, rf'\brun {name}\b')


if __name__ == '__main__':
    unittest.main()
