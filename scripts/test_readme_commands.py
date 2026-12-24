"""The commands a newcomer meets are the same ones everywhere, and the tested ones.

README.md repeats blocks of docs/tutorials/first-actor.md, which
scripts/tutorials/first-actor.sh runs every night. A block marked
`<!-- test: ID -->` in the README must be that page's, to the letter.
"""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parent.parent
BLOCK = re.compile(r'<!-- test: ([a-z0-9-]+) -->\n```bash\n(.*?)\n```\n', re.S)


def blocks(path):
    return dict(BLOCK.findall((ROOT / path).read_text()))


class ReadmeCommands(unittest.TestCase):
    def test_the_readme_repeats_the_tested_page(self):
        page = blocks('docs/tutorials/first-actor.md')
        readme = blocks('README.md')
        self.assertLessEqual({'download', 'install', 'new-rust', 'dev', 'try'}, set(readme))
        for name, text in readme.items():
            self.assertIn(name, page)
            self.assertEqual(text, page[name], f'README.md, block {name}: not the one that is tested')

    def test_the_first_command_comes_before_the_comparisons(self):
        lines = (ROOT / 'README.md').read_text().splitlines()
        first = lines.index('```bash')
        self.assertLess(first, 40, 'the first command is below the first screen')
        self.assertLess(first, lines.index('## How it compares'))

    def test_every_block_of_the_page_is_run(self):
        script = (ROOT / 'scripts/tutorials/first-actor.sh').read_text()
        # The languages' blocks and the store's are chosen by a variable.
        by_variable = {'new-rust', 'new-typescript', 'change-rust', 'change-typescript', 'moto-uvx', 'moto-pip', 'dev'}
        for name in set(blocks('docs/tutorials/first-actor.md')) - by_variable:
            self.assertRegex(script, rf'\brun {name}\b')


if __name__ == '__main__':
    unittest.main()
