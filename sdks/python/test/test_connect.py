"""What the connectors' modules make of the host's values: a Redis reply's tree,
MySQL's parameters, NATS' errors. The contract test (tests/connect_langs.rs) asks
them of real servers; here are the edges a server does not give."""

import unittest
from datetime import datetime, timedelta, timezone

import host_stub  # noqa: F401

from wasmkeep import mysql, nats, redis


def case(name, *values):
    c = type(name, (), {})()
    if values:
        c.value = values[0]
    return c


def node(name, *values):
    return case(f"Node_{name}", *values)


class Redis(unittest.TestCase):
    def test_a_flat_reply_is_rebuilt_into_its_tree(self):
        array, bulk = (lambda n: node("Array", n)), (lambda s: node("Bulk", s))
        for nodes, want in (
            ([], None),
            ([node("Nil")], None),
            ([node("Status", "OK")], "OK"),
            (
                [array(2), array(2), bulk(b"1-0"), array(2), bulk(b"f"), bulk(b"v"), array(2), bulk(b"2-0"), array(0)],
                [[b"1-0", [b"f", b"v"]], [b"2-0", []]],
            ),
            ([node("Map", 1), node("Status", "k"), node("Integer", 3)], [("k", 3)]),
            ([array(2), node("Error", "ERR x"), node("Map", 0)], [redis.ReplyError("ERR x"), []]),
            # Cut short: as far as it goes.
            ([array(3), node("Nil")], [None]),
            ([array(1), array(2), node("Integer", 1)], [[1]]),
        ):
            self.assertEqual(redis._tree(nodes), want)
        deep = [array(1)] * 10_000 + [node("Integer", 1)]
        self.assertIsInstance(redis._tree(deep), list)

    def test_arguments_and_text(self):
        self.assertEqual([redis._arg(a) for a in ("é", b"\0", 60, -1.5)], ["é".encode(), b"\0", b"60", b"-1.5"])
        self.assertRaises(TypeError, redis._arg, True)
        said = [redis.text(r) for r in (b"a", "OK", b"\xff", None, 1, redis.ReplyError("ERR"))]
        self.assertEqual(said, ["a", "OK", None, None, None, None])

    def test_a_script_may_have_written(self):
        for name, unknown in ((b"eval", True), (b"FCALL_RO", True), (b"GET", False)):
            e = redis._lifted(case("Error_Server", "ERR x"), name)
            self.assertEqual((str(e), e.unknown_outcome, e.safe_to_retry), ("server: ERR x", unknown, False))


class Mysql(unittest.TestCase):
    def test_parameters_keep_their_sign(self):
        tags = [mysql._typed(v).tag for v in (None, True, -1, 2**63 - 1, 2**63, 1.5, "a", bytearray(b"a"))]
        self.assertEqual(tags, ["null", "int64", "int64", "int64", "uint64", "float64", "text", "bytes"])
        for bad in (2**64, -(2**63) - 1):
            self.assertRaises(ValueError, mysql._typed, bad)
        self.assertRaises(ValueError, mysql.uint64, -1)

    def test_a_datetime_is_in_utc(self):
        at = datetime(2026, 11, 14, 13, 5, tzinfo=timezone(timedelta(hours=-5)))
        self.assertEqual(mysql.datetime(at).val, "2026-11-14T18:05:00")
        self.assertEqual(mysql.datetime(datetime(2026, 11, 14)).val, "2026-11-14T00:00:00")


class Nats(unittest.TestCase):
    def test_a_reply_too_large_means_that_the_request_went(self):
        e = case("Error_Connect", case("ConnectError_TooLarge"))
        said = [(str(x), x.unknown_outcome) for x in (nats._lifted(e, "publish"), nats._lifted(e, "request"))]
        self.assertEqual(
            said, [("too large: nothing was sent", False), ("too large: the request may have been delivered", True)]
        )

    def test_a_reply_header_is_found_without_case(self):
        reply = nats.Reply([("Content-Type", "a"), ("content-type", "b")], b"")
        self.assertEqual((reply.header("CONTENT-TYPE"), reply.header("x")), ("a", None))


if __name__ == "__main__":
    unittest.main()


class S3(unittest.TestCase):
    def test_retry(self):
        from wasmkeep import s3

        for kind, retry in (("Unavailable", True), ("UnknownOutcome", False)):
            error = s3._lift(case("Error_Connect", case("ConnectError_" + kind, "lost")), None)
            self.assertEqual((error.safe_to_retry, error.unknown_outcome), (retry, not retry))
        conflict = s3._lift(case("Error_Conflict"), None)
        self.assertEqual(conflict.kind, "conflict")
        self.assertFalse(conflict.safe_to_retry)
