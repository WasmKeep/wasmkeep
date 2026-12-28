"""Local integration test. Build the release ledger, CLI and ledgerload first."""
import asyncio
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parent))
import hot
import ledger_check
from kill import collect
from restart import ask
from restore import Proxy


class Pause(Proxy):
    """Stop one segment just before Moto sees it or just before the node hears back."""
    armed = False

    async def message(self, reader, bodiless=False):
        head, body = await super().message(reader, bodiless)
        request = head.splitlines()[0]
        if self.armed and request.startswith(b"PUT ") and b"wal" in request.split(b"/"):
            self.armed = False
            if self.after:
                self.waiting = asyncio.current_task()
                return head, body
        elif getattr(self, "waiting", None) is asyncio.current_task():
            self.waiting = None
            if b" 200 " not in request:
                raise ValueError(request)
        else:
            return head, body
        self.paused.set()
        await self.release.wait()
        raise ConnectionResetError("drop the paused message")


class Hot(unittest.IsolatedAsyncioTestCase):
    async def test_kill_during_a_batch(self):
        async with hot.local_bucket(Pause) as (env, proxy, moto):
            urllib.request.urlopen(urllib.request.Request(
                f"http://127.0.0.1:{moto}/ledger", method="PUT")).close()
            for after in (False, True):
                with tempfile.TemporaryDirectory() as tmp:
                    await self.kill(Path(tmp), env, proxy, after)

    async def kill(self, root, env, proxy, after):
        bucket = f"s3://ledger/kill-{int(after)}"
        port, cmd = hot.node_command(root, bucket)
        proxy.paused, proxy.release = asyncio.Event(), asyncio.Event()
        proxy.after = after
        node = subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            await hot.ready(port, node)
            async def post(ids):
                return await asyncio.to_thread(ask, port, "POST", "actor/ledger/a0/batch?ids=" + ids)
            self.assertEqual(await post("x,y"), (200, "1 x\n2 y"))
            self.assertEqual(await post("y,x"), (200, "2 y\n1 x"))
            proxy.armed = True
            pending = asyncio.create_task(post("z,w"))
            await asyncio.wait_for(proxy.paused.wait(), 10)
            self.assertFalse(pending.done())
        finally:
            node.kill()
            await asyncio.to_thread(node.wait)
            proxy.release.set()
        with self.assertRaises(OSError):
            await pending
        # Only remote state. The dead node's files are never opened.
        db = root / "export.sqlite"
        export = await asyncio.create_subprocess_exec(
            hot.CLI, "actor", "export", "default/default", "ledger/a0",
            "--bucket", bucket, "--output", db, "--tmpdir", root, env=env)
        self.assertEqual(await export.wait(), 0)
        rows = collect.rows(db, "a0", "ledger")
        self.assertEqual(rows, ["1 x", "2 y"] + (["3 z", "4 w"] if after else []))
        log = root / "ops.log"
        log.write_text("sent-batch 1 a0 x,y\nack-batch 2 a0 x,y 1,2\nsent-batch 3 a0 z,w\n")
        (root / "a0.txt").write_text("\n".join(rows) + "\n")
        self.assertEqual(ledger_check.main(["--log", str(log), "--exports", str(root)]), 0)


if __name__ == "__main__":
    unittest.main()
