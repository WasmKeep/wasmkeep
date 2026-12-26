"""The test kit against examples/orders, where WASMKEEP_BIN names a wasmkeep command: the
story that every SDK's kit is asked (crates/wasmkeep-sdk's is examples/orders/tests)."""

import contextlib
import io
import os
import unittest
from pathlib import Path

from wasmkeep.test_kit import NoAnswer, TestApp, every_death

PROJECT = Path(__file__).parents[3] / "examples/orders"
ORDERS = "/actor/orders/main"
KEY = {"idempotency-key": "k1"}


class WithoutTheCommand(unittest.TestCase):
    def test_what_is_missing_is_said(self):
        before = os.environ.get("WASMKEEP_BIN")
        os.environ["WASMKEEP_BIN"] = "/nowhere/wasmkeep"
        try:
            with self.assertRaisesRegex(RuntimeError, "needs the wasmkeep command"):
                TestApp(PROJECT)
        finally:
            os.environ.pop("WASMKEEP_BIN")
            if before is not None:
                os.environ["WASMKEEP_BIN"] = before


@unittest.skipUnless(os.environ.get("WASMKEEP_BIN"), "WASMKEEP_BIN names no wasmkeep")
class OnARealNode(unittest.TestCase):
    def test_an_order_sent_again_is_kept_once(self):
        with TestApp(PROJECT) as app:
            app.node_dies(after="save", actor="orders/main")
            with self.assertRaises(NoAnswer):
                app.post(ORDERS, "tea", KEY)
            self.assertEqual(app.get(ORDERS).text(), "tea\n")
            self.assertEqual(app.post(ORDERS, "tea", KEY).status, 200)
            self.assertEqual(app.get(ORDERS).text(), "tea\n")
            app.node_dies(before="save", actor="orders/main")
            with self.assertRaises(NoAnswer):
                app.post(ORDERS, "milk")
            self.assertEqual(app.get(ORDERS).text(), "tea\n")
            app.node_dies_now()
            self.assertEqual(app.deaths(), 3)

    def test_a_death_that_does_not_come_fails_the_test(self):
        with self.assertRaisesRegex(AssertionError, "was to die at a write of orders/other"):
            with TestApp(PROJECT, values={"A": "x=y"}, serve=["--no-alarms"]) as app:
                with self.assertRaisesRegex(ValueError, "no class x"):
                    app.node_dies(after="save", actor="x/y")
                app.node_dies(after="save", actor="orders/other")
                app.post(ORDERS, "tea")

    def test_an_order_is_kept_once_wherever_the_node_dies(self):
        def order(headers):
            def test(app):
                self.assertEqual(app.send_until_answered("POST", ORDERS, "tea", headers).status, 200)
                self.assertEqual(app.send_until_answered("GET", ORDERS).text(), "tea\n")

            return test

        every_death(PROJECT, order(KEY))
        # Without its key, one of the deaths leaves two.
        said = io.StringIO()
        with contextlib.redirect_stderr(said), self.assertRaisesRegex(AssertionError, r"tea\\ntea"):
            every_death(PROJECT, order({}))
        self.assertIn("every_death: the node died after save 1 of 1 was in the bucket", said.getvalue())

    def test_one_that_saves_nothing_or_otherwise_each_time_fails(self):
        with self.assertRaisesRegex(AssertionError, "saved nothing"):
            every_death(PROJECT, lambda app: None)
        orders = iter([1, 2])

        def test(app):
            for _ in range(next(orders)):
                app.send_until_answered("POST", ORDERS, "tea")

        with self.assertRaisesRegex(AssertionError, "does not save the same each time"):
            every_death(PROJECT, test)


if __name__ == "__main__":
    unittest.main()
