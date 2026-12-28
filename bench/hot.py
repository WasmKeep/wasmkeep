"""One warm strict ledger. Run from the repository root on Linux."""
import argparse
import asyncio
import csv
from contextlib import asynccontextmanager
import itertools
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import urllib.request

from metrics_delta import parse
from restart import ask, free_port
from restore import MOTO, Proxy

GUEST = "bench/ledger/target/wasm32-wasip2/release/ledger.wasm"
CLI = "target/release/wasmkeep"
LOAD = "target/release/ledgerload"
MODES = ["single", "prefilled", "queued"]


def cpu():
    fields = list(map(int, Path("/proc/stat").read_text().splitlines()[0].split()[1:9]))
    return sum(fields), fields[3]


async def busy(process=None):
    total, idle = cpu()
    if process is None:
        await asyncio.sleep(1)
    else:
        try:
            await asyncio.wait_for(process.wait(), 1)
        except asyncio.TimeoutError:
            pass
    end, rest = cpu()
    if end - total < 100:
        return 0
    return round(100 * (1 - (rest - idle) / (end - total)), 1)


def requests(port):
    status, body = ask(port, "GET", "metrics")
    if status != 200:
        raise RuntimeError("no node metrics")
    counts = {}
    for (name, labels), value in parse(body).items():
        if name == "wasmkeep_bucket_requests_total":
            method = dict(labels)["operation"].upper()
            counts[method] = counts.get(method, 0) + int(value)
    if not counts.get("PUT"):
        raise RuntimeError("missing PUT counter")
    return counts


def load():
    return round(os.getloadavg()[0], 2)


async def ready(port, node):
    for _ in range(450):
        if node.poll() is not None:
            break
        try:
            if (await asyncio.to_thread(ask, port, "GET", "_wasmkeep/ready"))[0] == 200:
                return
        except OSError:
            pass
        await asyncio.sleep(0.2)
    raise RuntimeError("node did not start")


def node_command(root, bucket):
    port, cluster = free_port(), free_port()
    target = f"http://127.0.0.1:{port}"
    cmd = [CLI, "serve", "--actor", f"ledger={GUEST}", "--bucket", bucket,
           "--node-id", "bench", "--data-dir", root / "data", "--cache-dir", root / "cache",
           "--listen", f"127.0.0.1:{port}", "--advertise", target,
           "--cluster-listen", f"127.0.0.1:{cluster}", "--cluster-advertise", f"https://127.0.0.1:{cluster}"]
    return port, cmd


async def trial(root, bucket, env, delay, writers, half, mode, duration, proxy):
    port, cmd = node_command(root, bucket)
    target = f"http://127.0.0.1:{port}"
    if not proxy:
        metrics = free_port()
        cmd.extend(["--metrics-listen", f"127.0.0.1:{metrics}"])
    with tempfile.TemporaryFile() as log:
        node = subprocess.Popen(cmd, env=env, stdout=log, stderr=log)
        try:
            await ready(port, node)
            async def call(method, endpoint):
                return await asyncio.to_thread(ask, port, method, "actor/ledger/a0/" + endpoint)
            # Warm the write path. Exercise overlapping retries and malformed input.
            for ids, expected in [("a,b", "1 a\n2 b"), ("b,a", "2 b\n1 a"), ("b,c", "2 b\n3 c")]:
                if await call("POST", "batch?ids=" + ids) != (200, expected):
                    raise ValueError("batch retry failed")
            if (await call("POST", "batch?ids=d,d"))[0] != 400 or await call("GET", "export") != (200, "1 a\n2 b\n3 c"):
                raise ValueError("bad export after rejected batch")
            if proxy:
                proxy.delay = delay / 1000
            if await call("POST", "op?id=warm") != (200, "4"):
                raise ValueError("warm-up failed")
            while duration >= 60 and (load() >= os.cpu_count() * .75 or await busy() >= 75):
                print("waiting for quiet", load(), flush=True)
                await asyncio.sleep(5)
                await call("GET", "head")
            command = [LOAD, "hot", "--target", target, "--actors", "1", "--writers", str(writers),
                       "--mode", mode, "--duration", str(duration), "--log", root / "ops.log"]
            if half:
                command.append("--half-reads")
            before = load()
            initial = proxy.requests.copy() if proxy else requests(metrics)
            process = await asyncio.create_subprocess_exec(*command, stdout=asyncio.subprocess.PIPE)
            peak, high = 0, before
            while process.returncode is None:
                try:
                    peak = max(peak, await asyncio.wait_for(busy(process), 3))
                except asyncio.TimeoutError:
                    peak = 100
                high = max(high, load())
            after = load()
            final = proxy.requests if proxy else requests(metrics)
            delta = {k: v - initial.get(k, 0) for k, v in final.items()}
            if proxy:
                proxy.delay = 0
            output, _ = await process.communicate()
            if process.returncode:
                raise RuntimeError("load generator failed")
            row = next(csv.DictReader(output.decode().splitlines()))
            n = int(row["confirmed"])
            groups = sum(int(row[f"b{i}"]) for i in range(1, 11))
            if (not n or int(row["failures"]) or int(row["reads"]) != half * n
                    or await call("GET", "head") != (200, str(n + 4))):
                raise ValueError(row)
            # Regression: a writer cannot join the group that waited for
            # its own acknowledgement. Even on an empty queue, send the
            # first arrival immediately. Reads can change the alternation.
            if mode == "queued" and not half and writers > 1 and int(row[f"b{writers}"]):
                raise ValueError("writer joined its own waiting group")
            result = dict(load_before=before, load_after=after, load_peak=high, cpu_peak=peak,
                          disturbed=int(peak >= 90 or high >= os.cpu_count()), **row,
                          mean_batch=round(n / groups, 5))
            result.update(puts=delta["PUT"], puts_id=round(delta["PUT"] / n, 6),
                          requests=sum(delta.values()))
            return result
        except Exception:
            log.seek(0)
            print(log.read().decode(errors="replace")[-1200:])
            raise
        finally:
            if proxy:
                proxy.delay = 0
            node.terminate()
            await asyncio.to_thread(node.wait, 60)


@asynccontextmanager
async def local_bucket(proxy_type=Proxy):
    port = free_port()
    server = ["moto_server"] if shutil.which("moto_server") else ["uvx", "--offline", "--from", MOTO, "moto_server"]
    moto = subprocess.Popen([*server, "-H", "127.0.0.1", "-p", str(port)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(100):
            if moto.poll() is not None:
                raise RuntimeError("need cached moto_server")
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/moto-api/").close()
                break
            except OSError:
                await asyncio.sleep(.1)
        proxy = proxy_type(port)
        listener = await asyncio.start_server(proxy.serve, "127.0.0.1", 0, limit=1 << 20)
        env = dict(PATH=os.environ["PATH"], AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test",
                   AWS_REGION="us-east-1", AWS_ALLOW_HTTP="true",
                   AWS_ENDPOINT_URL=f"http://127.0.0.1:{listener.sockets[0].getsockname()[1]}")
        async with listener:
            yield env, proxy, port
    finally:
        moto.terminate()
        moto.wait()


async def local(args):
    async with local_bucket() as (env, proxy, port):
        await matrix(args, env, proxy, port)


async def matrix(args, env, proxy, port):
    cells = ((repeat, delay, writers, half, mode)
             for delay, writers, half, repeat, mode in itertools.product(
                 [200, 20, 0], [10, 4, 1], [0, 1], range(1, 4), MODES))
    if args.smoke:
        cells = [(1, 20, 4, 1, mode) for mode in MODES] + [(1, 20, 10, 0, "queued")]
    done = set()
    if args.output.exists():
        with args.output.open() as src:
            for r in csv.DictReader(src):
                if (float(r["seconds"]) < 60) != args.smoke:
                    raise ValueError("keep smoke runs separate")
                if r["disturbed"] == "0":
                    done.add(tuple(r[k] for k in ("repeat", "delay_ms", "writers", "half_reads", "mode")))
    for cell in cells:
        if tuple(map(str, cell)) in done:
            continue
        repeat, delay, writers, half, mode = cell
        while True:
            print(time.strftime("%H:%M:%S"), cell, load(), flush=True)
            with tempfile.TemporaryDirectory() as tmp:
                urllib.request.urlopen(urllib.request.Request(
                    f"http://127.0.0.1:{port}/moto-api/reset", method="POST")).close()
                urllib.request.urlopen(urllib.request.Request(
                    f"http://127.0.0.1:{port}/ledger", method="PUT")).close()
                data = await trial(Path(tmp), "s3://ledger/hot", env, delay, writers, half, mode,
                                   1 if args.smoke else 60, proxy)
                row = dict(repeat=repeat, delay_ms=delay, writers=writers, half_reads=half, mode=mode,
                           **data, including_setup=sum(proxy.requests.values()))
                proxy.requests.clear()
            with args.output.open("a") as out:
                writer = csv.DictWriter(out, list(row), lineterminator="\n")
                if not out.tell():
                    writer.writeheader()
                writer.writerow(row)
            print(row, flush=True)
            if not row["disturbed"] or args.smoke:
                break


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--smoke", action="store_true")
    asyncio.run(local(parser.parse_args()))
