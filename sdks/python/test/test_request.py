"""What every SDK reads of a request, and answers for a failed call
(crates/wasmkeep-sdk/src/request-vectors.txt)."""

import types
import unittest
from pathlib import Path

import host_stub  # noqa: F401 - before wasmkeep

import wasmkeep
from wasmkeep.headers import Headers

VECTORS = Path(__file__).parents[3] / "crates/wasmkeep-sdk/src/request-vectors.txt"


def request(headers, authority=None):
    pairs = [tuple(h.split(": ", 1)) for h in headers.split(" ;; ") if h]
    return types.SimpleNamespace(fields=Headers(pairs), authority=authority)


def said(what, given):
    if what == "scheme":
        return wasmkeep.scheme(request(given))
    if what == "caller":
        who = wasmkeep.caller(request(given))
        if who.kind != "actor":
            assert who.address is None
            return who.kind
        a = who.address
        return f"actor {a.tenant} {a.class_name} {a.name.encode().hex()}"
    assert what == "unavailable", what
    r = wasmkeep.unavailable(wasmkeep.CallError(given, "why", "why"))
    return f"{r.status} {dict(r.headers).get('retry-after', '-')} {r.body.removesuffix(chr(10))}"


class Request(unittest.TestCase):
    def test_vectors(self):
        lines = [v for v in VECTORS.read_text(encoding="utf-8").split("\n") if v and v[0] != "#"]
        self.assertGreater(len(lines), 50)
        for line in lines:
            what, given, want = line.split("|")
            self.assertEqual(said(what, given), want, line)

    def test_host_is_the_authority_and_no_header(self):
        self.assertEqual(wasmkeep.host(request("", "shop.example")), "shop.example")
        self.assertIsNone(wasmkeep.host(request("host: spoofed")))

    def test_another_error_is_not_worth_a_retry(self):
        self.assertEqual(wasmkeep.unavailable(ValueError("why")).status, 500)


if __name__ == "__main__":
    unittest.main()
