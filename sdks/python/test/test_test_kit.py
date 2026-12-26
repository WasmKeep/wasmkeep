"""The test kit against examples/orders, where WASMKEEP_BIN names a wasmkeep command: what
every SDK's kit is asked, with one list of what comes of it (sdks/test-kit-story.txt)."""

import contextlib
import io
import os
import unittest
from pathlib import Path
from unittest import mock

from wasmkeep.test_kit import NoAnswer, TestApp, every_death

ROOT = Path(__file__).parents[3]
PROJECT = ROOT / "examples/orders"
ORDERS = "/actor/orders/main"
KEY = {"idempotency-key": "k1"}


def orders(app):
    return app.send_until_answered("GET", ORDERS).text().rstrip("\n").replace("\n", ",")


def answered(send, *args):
    try:
        send(*args)
        return "an answer"
    except NoAnswer:
        return "no answer"


class Story(unittest.TestCase):
    def setUp(self):
        self.told = []

    def note(self, line):
        """One line of what came; the same again is noted once."""
        if self.told[-1:] != [line]:
            self.told.append(line)

    def told_is(self, name):
        part = (ROOT / "sdks/test-kit-story.txt").read_text().split(f"\n[{name}]\n")[1]
        self.assertEqual(self.told, part.split("\n\n")[0].rstrip("\n").split("\n"), name)
        self.told = []

    def fails(self, test, error=AssertionError):
        with self.assertRaises(error) as raised:
            test()
        return str(raised.exception)


class WithoutTheCommand(Story):
    def test_what_is_missing_is_said(self):
        with mock.patch.dict(os.environ, WASMKEEP_BIN="/nowhere/wasmkeep"):
            said = self.fails(lambda: TestApp(PROJECT), RuntimeError)
        self.note(f"fails: {said.split(' (here')[0]}")
        self.told_is("without the command")


class WhereARealNodeCannotBeBroughtTo(Story):
    def setUp(self):
        super().setUp()
        fake = mock.patch.dict(os.environ, WASMKEEP_BIN=str(ROOT / "sdks/test-kit-fake.py"))
        fake.start()
        self.addCleanup(fake.stop)

    def test_an_answer_that_does_not_come_whole(self):
        with TestApp("plain", values={"A": "x=y"}) as app:
            for path in ["refused", "cut"]:
                self.note(f"{path}, once: {answered(app.get, '/' + path)}")
                there = app.send_until_answered("GET", f"/{path}").text().rstrip()
                self.note(f"{path}, until answered: {there}")
            self.note(f"echo: {app.post('/echo', bytes([0, 0xFF, 0x41])).body.hex()}")
            self.note(f"deaths: {app.deaths()}")
        self.told_is("an answer that does not come whole (plain)")

    def test_a_test_that_would_pass(self):
        def scope(project, death):
            with TestApp(project) as app:
                if death:
                    app.node_dies(after="save", actor="orders/main")

        def closed():
            app = TestApp("plain")
            app.node_dies(after="save", actor="orders/main")
            app.close()

        def failing(app):
            raise ValueError("the test")

        for test in [lambda: scope("plain", True), closed]:
            self.note(f"fails: {self.fails(test)}")
            self.told_is("a forgotten last step (plain)")
        self.note(f"fails: {self.fails(lambda: scope('gone', False), RuntimeError)}")
        self.told_is("a kit that cannot be asked (gone)")
        self.note(f"fails: {self.fails(lambda: every_death('no-count', lambda app: None), RuntimeError)}")
        self.told_is("every death, without a count (no-count)")
        self.note(f"fails: {self.fails(lambda: every_death('plain', failing), RuntimeError)}")
        self.told_is("every death, no word on a failure (plain)")


@unittest.skipUnless(os.environ.get("WASMKEEP_BIN"), "WASMKEEP_BIN names no wasmkeep")
class OnARealNode(Story):
    def test_an_order_sent_again(self):
        with TestApp(PROJECT) as app:
            app.node_dies(after="save", actor="orders/main")
            self.note(f"after-save: {answered(app.post, ORDERS, 'tea', KEY)}")
            self.note(f"orders: {orders(app)}")
            self.note(f"sent again: {app.post(ORDERS, 'tea', KEY).status}")
            self.note(f"orders: {orders(app)}")
            app.node_dies(before="save", actor="orders/main")
            self.note(f"before-save: {answered(app.post, ORDERS, 'milk')}")
            self.note(f"orders: {orders(app)}")
            app.node_dies_now()
            self.note(f"deaths: {app.deaths()}")
        self.told_is("an order sent again")

    def test_a_death_that_does_not_come(self):
        def test():
            with TestApp(PROJECT, values={"A": "x=y"}, serve=["--no-alarms"]) as app:
                refused = self.fails(lambda: app.node_dies(after="save", actor="x/y"), ValueError)
                self.note(f"refused: {refused.split(' in ')[0]}")
                app.node_dies(after="save", actor="orders/other")
                self.note(f"sent: {app.send_until_answered('POST', ORDERS, 'tea').status}")

        self.note(f"fails: {self.fails(test)}")
        self.told_is("a death that does not come")

    def one_order(self, headers):
        died = 0

        def test(app):
            nonlocal died
            app.send_until_answered("POST", ORDERS, "tea", headers)
            before, died = died, app.deaths()
            there = orders(app)
            self.note(f"{'a' if died > before else 'no'} death: {there}")
            self.assertEqual(there, "tea")

        return test

    def test_every_death(self):
        every_death(PROJECT, self.one_order(KEY))
        self.note("passes")
        self.told_is("every death, with a key")

        said = io.StringIO()
        with contextlib.redirect_stderr(said):
            self.fails(lambda: every_death(PROJECT, self.one_order({})))
        self.note("fails")
        self.told_is("every death, without a key")
        self.note(said.getvalue().strip().removeprefix("test kit: "))
        self.told_is("where it was")

    def test_every_death_of_a_test_that_proves_nothing(self):
        self.note(f"fails: {self.fails(lambda: every_death(PROJECT, lambda app: None))}")
        self.told_is("every death, nothing saved")
        runs = 0

        def test(app):
            nonlocal runs
            runs += 1
            for _ in range(runs):
                app.send_until_answered("POST", ORDERS, "tea")

        self.note(f"fails: {self.fails(lambda: every_death(PROJECT, test))}")
        self.told_is("every death, otherwise each time")


if __name__ == "__main__":
    unittest.main()
