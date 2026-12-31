"""Three loopback nodes, a segment relay on a, and a private Moto for live.py."""

import contextlib
import http.client
import os
import pathlib
import socket
import subprocess
import sys
import time

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def port(*addresses):
    with contextlib.ExitStack() as stack:
        number = 0
        for ip in addresses:
            sock = stack.enter_context(socket.socket())
            sock.bind((ip, number))
            number = sock.getsockname()[1]
        return number


def stop(child):
    if child.poll() is None:
        child.terminate()
        try:
            child.wait(timeout=70)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


@contextlib.contextmanager
def local(args):
    out = args.out
    args.nodes = dict(zip("abc", ("127.0.0.2", "127.0.0.3", "127.0.0.4")))
    host, a = "127.0.0.1", args.nodes["a"]
    bucket = "wasmkeep-test"
    args.bucket = f"s3://{bucket}/live"
    args.http, args.ctl, cluster = (port(*args.nodes.values()) for _ in range(3))
    args.relay, endpoint, moto = port(a), port(a), port(host)
    # No ambient endpoint, proxy, credentials or telemetry in a local run.
    env = dict(PATH=os.environ["PATH"], HOME=str(out), TMPDIR=str(out), PYTHONDONTWRITEBYTECODE="1",
               AWS_REGION="us-east-1", AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test",
               AWS_ALLOW_HTTP="true", AWS_ENDPOINT=f"http://{host}:{moto}", WASMKEEP_OPERATOR="trial",
               TOKIO_WORKER_THREADS="2", RAYON_NUM_THREADS="2")
    with contextlib.ExitStack() as stack:
        def launch(name, address, command, **extra):
            with (out / f"{name}.log").open("wb") as log:
                child = subprocess.Popen(command, cwd=out, stdout=log, stderr=log, env={**env, **extra})
            stack.callback(stop, child)
            for _ in range(200):
                if child.poll() is not None:
                    break
                try:
                    with socket.create_connection(address, timeout=1):
                        return
                except OSError:
                    time.sleep(0.1)
            raise RuntimeError(f"see {name}.log")

        launch("moto", (host, moto), ["moto_server", "-H", host, "-p", str(moto)])
        con = http.client.HTTPConnection(host, moto, timeout=10)
        con.request("PUT", "/" + bucket, b"")
        if con.getresponse().status != 200:
            raise RuntimeError("creating fixture bucket")
        con.close()
        ledger = ROOT / "bench/ledger/target/wasm32-wasip2/release/ledger.wasm"
        test = ROOT / "crates/wasmkeep-server/tests/guests/test-actor/target/wasm32-wasip2/release/test_actor.wasm"
        subprocess.run([args.binary, "app", "format", "--enable", "--app", "kill/main", "--bucket", args.bucket],
                       env=env, cwd=out, check=True, timeout=60)
        gated = args.cell == "gated"
        if gated:
            args.metrics = port(*args.nodes.values())
            args.receiver = f"{host}:{port(host)}"
            (out / "receiver.env").write_text(f"RECEIVER={args.receiver}\n")
            classes = ["--writes", "ledger=gated", "--config", "ledger=receiver.env"]
        else:
            classes = ["--actor", f"ledgerb={ledger}", "--actor", f"ledgerh={ledger}",
                       "--actor", f"t={test}", "--writes", "ledgerb=batched", "--writes", "ledgerh=peer-held"]
        subprocess.run([args.binary, "deploy", "--no-project", "--app", "kill/main", "--bucket", args.bucket,
                        "--actor", f"ledger={ledger}", *classes],
                       env=env, cwd=out, check=True, timeout=60)
        python = [sys.executable, "-IB"]
        if not gated:
            launch("relay", (a, args.relay), [*python, HERE / "uploads.py", "--listen", f"{a}:{endpoint}",
                   "--control", f"{a}:{args.relay}", "--allow", host, "--events", "uploads.jsonl"])
        for node, ip in args.nodes.items():
            clock = []
            if node == "a" and args.cell == "clock":
                subprocess.run(["cc", "-shared", "-fPIC", "-Wall", "-Wextra", "-Werror", "-O2",
                                HERE / "clock.c", "-o", out / "clock.so"], env=env, check=True)
                clock = ["--clock", str(out / "clock.so")]
            listen = f"{ip}:{args.http}"
            extra = ["--metrics-listen", f"{ip}:{args.metrics}", "--allow-outbound", host] if gated else []
            launch(f"control-{node}", (ip, args.ctl),
                   [*python, HERE / "node.py", "--listen", f"{ip}:{args.ctl}", "--allow", host,
                    "--events", f"events-{node}.jsonl", "--log", f"node-{node}.log", *clock, "--",
                    args.binary, "serve", "--bucket", args.bucket, "--app", "kill/main", "--node-id", node,
                    "--data-dir", f"data-{node}", "--cache-dir", "cache", "--no-placement", "--blob-links", "node",
                    "--listen", listen, "--advertise", f"http://{listen}", "--cluster-listen", f"{ip}:{cluster}",
                    "--cluster-advertise", f"https://{ip}:{cluster}", *extra],
                   **({"AWS_ENDPOINT": f"http://{a}:{endpoint}"} if node == "a" and not gated else {}))
        # CLI reads and independent ownership probes go straight to Moto.
        with contextlib.chdir(out):
            old = os.environ.copy()
            try:
                os.environ.clear()
                os.environ.update(env)
                yield
            finally:
                os.environ.clear()
                os.environ.update(old)
