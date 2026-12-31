"""What the clients say of an answer (client-error-vectors.txt): each error's
kind and text, the same in every SDK."""

import unittest
from pathlib import Path

from host_stub import Response, fail, install

from wasmkeep import aggregate, db, directory, kv, queue, shard, workflow
from wasmkeep._call import CallFailed

VECTORS = Path(__file__).parents[3] / "crates/wasmkeep-sdk/src/client-error-vectors.txt"


def answer(a):
    """Answers every call as a vector says."""

    def host(_address, _request):
        if a.startswith("call:"):
            _, case, *detail = a.split(":", 2)
            raise fail(case, *detail)
        status, body = a.split(" ", 1)
        headers = [("X-WasmKeep-Outcome", "unknown")] if status.endswith("?") else []
        return Response(int(status.rstrip("?")), body.encode(), headers)

    install(host)


def of_kv(kind, a):
    if a == "kind":
        raise kv.KvError(kind)
    kv.Client("kv", 1).put("k", "v")


CLIENTS = {
    "kv": of_kv,
    "queue": lambda *_: queue.Client("queue/jobs").send("m"),
    "workflow": lambda *_: workflow.Client("orders").status("o1"),
    "workflow-start": lambda *_: workflow.Client("orders").start("o1"),
    "workflow-cancel": lambda *_: workflow.Client("orders").cancel("o1"),
    "aggregate": lambda *_: aggregate.Client("t").read(["s"]),
    "db": lambda *_: db.Client("db/main").query("SELECT 1"),
    "shard": lambda *_: shard.Admin("kv", "m").summary(),
    "directory": lambda *_: directory.Client("directory/d").entries(),
}


class ClientErrors(unittest.TestCase):
    def test_every_error_has_its_kind_and_its_text(self):
        lines = [l for l in VECTORS.read_text().splitlines() if l and not l.startswith("#")]
        self.assertGreater(len(lines), 25)
        for line in lines:
            with self.subTest(line):
                client, a, kind, text = line.split("|", 3)
                answer(a)
                with self.assertRaises(Exception) as raised:
                    CLIENTS[client](kind, a)
                e = raised.exception
                if isinstance(e, CallFailed):
                    got = "call"
                elif isinstance(e, directory.DirectoryError):
                    got = str(e.status)
                else:
                    got = e.kind
                self.assertEqual((got, str(e)), (kind, text))


if __name__ == "__main__":
    unittest.main()
