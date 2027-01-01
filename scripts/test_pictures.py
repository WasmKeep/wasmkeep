#!/usr/bin/env python3
"""The docs' drawn pictures are what scripts/pictures draws, and everyone can read and stop them."""
import re
import subprocess
import sys
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SVG = "{http://www.w3.org/2000/svg}"
MOVING = {"gated_writes", "kill_a_node", "what_saved_means"}


class Pictures(unittest.TestCase):
    def test_each_is_drawn_by_its_script(self):
        listed = re.search(r"for picture in (.*); do", (ROOT / "scripts/pictures/draw.sh").read_text()).group(1).split()
        self.assertEqual(sorted(listed), sorted(p.stem for p in (ROOT / "scripts/pictures").glob("*.py") if p.stem != "kit"))
        for name in listed:
            with self.subTest(name):
                drawn = subprocess.run([sys.executable, "-I", "-B", str(ROOT / f"scripts/pictures/{name}.py")], capture_output=True, text=True, check=True).stdout
                kept = (ROOT / f"docs/images/{name.replace('_', '-')}.svg").read_text()
                self.assertTrue(drawn == kept, "run scripts/pictures/draw.sh")
                picture = ET.fromstring(kept)
                self.assertTrue(picture.find(f"{SVG}title").text and picture.find(f"{SVG}desc").text)
                if name in MOVING:
                    self.assertIn("prefers-reduced-motion:reduce", kept)
                    self.assertIn("#still:target *{animation:none!important}", kept)

    def test_a_moving_picture_can_be_stopped(self):
        """docs/site.js gives each `class="moving"` a button."""
        for page in (ROOT / "docs").rglob("*.md"):
            for tag in re.findall(r"<img [^>]*>", page.read_text()):
                name = re.search(r'src="[^"]*?([\w-]+)\.svg"', tag)
                if name and name.group(1).replace("-", "_") in MOVING:
                    self.assertIn('class="moving"', tag, page)


if __name__ == "__main__":
    unittest.main()
