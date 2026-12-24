"""Restore the known soak fixture only; never start arbitrary archived code."""
import argparse
import csv
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import own_port  # noqa: E402


def run(args):
    try:
        return subprocess.run(args, check=True, capture_output=True, timeout=300).stdout
    except subprocess.CalledProcessError as error:
        # Preserve the underlying CLI error, even after scratch cleanup.
        print(error.stderr.decode(errors="replace"), file=sys.stderr, end="", flush=True)
        raise


def bucket_url(value):
    match = re.fullmatch(r"s3://([a-zA-Z0-9.-]+)(?:/([a-zA-Z0-9/_-]+))?", value)
    if not match:
        raise ValueError("expected an S3 bucket URL with a simple prefix")
    return match[1], (match[2] or "").strip("/")


def disjoint(source, scratch):
    sb, sp = bucket_url(source)
    db, dp = bucket_url(scratch)
    if sb == db and (not sp or not dp or sp == dp or
                     sp.startswith(dp + "/") or dp.startswith(sp + "/")):
        raise ValueError("source and scratch roots must not overlap")


def floors(path):
    data = json.loads(Path(path).read_text())
    if not isinstance(data, dict) or not data:
        raise ValueError("acknowledgement snapshot must be a nonempty path-to-count object")
    for route, value in data.items():
        if not re.fullmatch(r"/actor/t/[a-zA-Z0-9_-]+/durable", route):
            raise ValueError("only soak fixture durable routes are accepted")
        if type(value) is not int or value <= 0:
            raise ValueError("each sampled actor must have acknowledged durable writes")
    return data


def http(addr, path, method="GET", body=None):
    request = urllib.request.Request(f"http://{addr}{path}", method=method,
                                     data=body if body is not None else (b"" if method == "POST" else None))
    # Ignore proxy environment variables for private listeners.
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=5) as r:
        return r.read().decode()


def http_served(addr, path, method="GET", body=None):
    """Like a client: retry a 503 (Retry-After) for up to 30 s. An actor
    restore or delete publishes its outcome while the node is still ending
    its old hold of the actor (shipping the replacement's snapshot), and
    the actor answers 503 until then."""
    deadline = time.monotonic() + 30
    while True:
        try:
            return http(addr, path, method, body)
        except urllib.error.HTTPError as error:
            if error.code != 503 or time.monotonic() >= deadline:
                raise
            time.sleep(0.2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", help="running soak fixture's S3 root; never mutated by this drill")
    parser.add_argument("--acks", help="JSON route -> max durable count, captured before invocation")
    parser.add_argument("--output", help="CSV measurement file")
    args = parser.parse_args()
    if bool(args.source) != bool(args.acks):
        parser.error("--source and --acks must be supplied together")
    expected = floors(args.acks) if args.acks else {}
    bucket = os.environ["WASMKEEP_TEST_S3_BUCKET"]
    if not re.fullmatch(r"[a-zA-Z0-9.-]+", bucket):
        raise ValueError("WASMKEEP_TEST_S3_BUCKET must be a bucket name, not a prefix")
    scratch = f"s3://{bucket}/restore-drill-{uuid.uuid4().hex}"
    source = args.source or scratch + "/source"
    if args.source:
        disjoint(source, scratch)
    archive, restored = scratch + "/archive", scratch + "/restored"
    binary = str(Path(os.environ["DRILL_BIN"]).resolve())
    wasm = Path(os.environ["DRILL_WASM"]).resolve()
    fixture = wasm.read_bytes()
    blob_wasm = Path(os.environ["DRILL_BLOB_WASM"]).resolve()
    aws = ["aws", "--no-cli-pager"]
    if os.environ.get("AWS_ENDPOINT"):
        aws += ["--endpoint-url", os.environ["AWS_ENDPOINT"]]
    aws += ["s3api"]
    # aws CLI is used only for scratch enumeration, fixture checks and cleanup.
    def objects(url):
        b, p = bucket_url(url)
        return json.loads(run(aws + ["list-objects-v2", "--bucket", b,
                                    "--prefix", p + "/", "--output", "json"])).get("Contents", [])

    def cli(*words):
        return run([binary, *words])

    children, logs = [], []
    stop = threading.Event()
    writer = None
    rows = []
    failure = None
    owned = False
    def measure(name, action):
        print(f"{name}...", flush=True)
        start = time.monotonic_ns()
        result = action()
        rows.append((name, time.monotonic_ns() - start, "ns"))
        return result

    with tempfile.TemporaryDirectory(prefix="wasmkeep-drill-") as directory:
        directory = Path(directory)
        # An exact project replaces archived configuration, fronts and policies.
        # Only the owned scratch root is redeployed; an external source is read-only.
        project = directory / "wasmkeep.toml"
        project.write_text(
            '[app]\ntenant = "restore-drill"\nname = "fixture"\n'
            '[classes.t]\ncomponent = ' + json.dumps(str(wasm)) + '\naccess = "open"\n')
        def node(root, name):
            path = directory / f"{name}.log"
            # Follow restore fences through the rooted, audited fixture deploy.
            # The restored deploy is replaced with the clean local project below.
            # The restored node is a throwaway copy: with alarms on, it would run
            # the app's side effects a second time.
            def spawn():
                addr = own_port.picked()
                log = path.open("wb")
                logs.append(log)
                child = subprocess.Popen([binary, "serve", "--no-secrets", "--app", "restore-drill/fixture",
                    "--bucket", root, "--node-id", name, "--listen", addr,
                    "--advertise", f"http://{addr}", "--cluster-plaintext", "accept",
                    "--metrics-listen", "127.0.0.1:0", "--data-dir", str(directory / name),
                    *(["--no-alarms"] if "restored" in name else [])],
                    stdout=log, stderr=log, env={**os.environ, "TOKIO_WORKER_THREADS": "2"})
                children.append(child)
                return child
            child, addr, metrics = own_port.start(spawn, path, 60)
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                if child.poll() is not None:
                    raise RuntimeError(f"{name} exited before readiness")
                try:
                    http(addr, "/_wasmkeep/ready")
                    return addr, metrics
                except (OSError, urllib.error.URLError):
                    time.sleep(0.2)
            raise RuntimeError(f"{name} did not become ready")

        def files_drill():
            # Even with --source, these writes stay in the owned scratch root.
            # The fleet's running soak fixture is never changed or redeployed.
            live = scratch + "/files-source"
            backup = scratch + "/files-archive"
            target = scratch + "/files-restored"
            assets = directory / "assets"
            assets.mkdir()
            (assets / "fixture.txt").write_text("static fixture")
            file_project = directory / "files.toml"
            file_project.write_text(
                '[app]\ntenant = "restore-drill"\nname = "fixture"\n'
                '[classes.blob]\ncomponent = ' + json.dumps(str(blob_wasm)) +
                '\naccess = "open"\n[assets]\ndir = ' + json.dumps(str(assets)) + '\n')
            cli("deploy", "--project", str(file_project), "--no-build", "--yes", "--bucket", live)
            original, _ = node(live, "files-source")
            route = "/actor/blob/file"
            http(original, route + "/touch", "POST")
            http(original, route + "/b/saved.txt?type=text/plain", "PUT", b"saved file")
            measure("files_backup_create", lambda: cli("backup", "create", "--bucket", live,
                    "--app", "restore-drill/fixture", "--to", backup))
            cli("backup", "verify", "--from", backup)
            measure("files_backup_restore", lambda: cli("backup", "restore", "--from", backup,
                    "--app", "restore-drill/fixture", "--bucket", target))
            # Check the archived code before starting it, just as for the soak.
            for obj in objects(target):
                if obj["Key"].endswith(".wasm"):
                    dest = directory / "file-component.wasm"
                    run(aws + ["get-object", "--bucket", bucket, "--key", obj["Key"], str(dest)])
                    if not obj["Key"].endswith("/blob.wasm") or dest.read_bytes() != blob_wasm.read_bytes():
                        raise RuntimeError("unexpected file fixture component")
            recovered, _ = node(target, "files-restored")
            if http(recovered, route + "/b/saved.txt") != "saved file":
                raise RuntimeError("whole-app restore lost the actor file")
            if http(recovered, "/fixture.txt") != "static fixture":
                raise RuntimeError("whole-app restore lost the static asset")

            def restore_actor():
                cli("actor", "restore", "blob/file", "--app", "restore-drill/fixture",
                    "--bucket", target, "--from", backup)

            # Rewinding rows within the same incarnation must keep newer bytes.
            http(recovered, route + "/b/saved.txt", "PUT", b"newer file")
            restore_actor()
            if http_served(recovered, route + "/b/saved.txt") != "newer file":
                raise RuntimeError("actor restore rewound file contents")
            http(recovered, route + "/delete-durable", "POST")
            # S3 Last-Modified has whole-second resolution. A restore whose
            # request ties the delete's timestamp is correctly superseded.
            time.sleep(1.1)
            http_served(recovered, route + "/touch", "POST")
            http(recovered, route + "/b/current.txt", "PUT", b"current incarnation")
            def current_key():
                keys = [o["Key"] for o in objects(target)
                        if "/blobs/" in o["Key"] and o["Key"].endswith("/current.txt")]
                if len(keys) != 1:
                    raise RuntimeError("expected exactly one current file namespace")
                return keys[0]
            namespace = current_key()
            restore_actor()
            if current_key() != namespace or http_served(recovered, route + "/b/current.txt") != "current incarnation":
                raise RuntimeError("actor restore changed the current file namespace")
            try:
                http_served(recovered, route + "/b/saved.txt")
            except urllib.error.HTTPError as error:
                if error.code != 404:
                    raise
            else:
                raise RuntimeError("actor restore resurrected the deleted file namespace")
            rows.extend([("files_checked", 1, "count"), ("assets_checked", 1, "count"),
                         ("actor_file_restores_checked", 2, "count")])

        try:
            if objects(scratch):
                raise RuntimeError("scratch root is not empty")
            owned = True
            if not args.source:
                cli("deploy", "--app", "restore-drill/fixture", "--no-project", "--bucket", source,
                    "--actor", f"t={wasm}")
                first, _ = node(source, "source-a")
                second, _ = node(source, "source-b")
                routes = [f"/actor/t/drill-{i}/durable" for i in range(4)]
                for route in routes:
                    expected[route] = int(http(first, route, "POST"))
                # Modest real traffic throughout create/verify/restore, not a load test.
                errors, acknowledgements = [], []
                def write():
                    turn = 0
                    while not stop.wait(0.1):
                        try:
                            route = routes[turn % len(routes)]
                            value = int(http([first, second][turn % 2], route, "POST"))
                            acknowledgements.append((route, value))
                            turn += 1
                        except Exception as error:
                            errors.append(str(error))
                            return
                writer = threading.Thread(target=write)
                writer.start()
            before_create = len(acknowledgements) if writer else 0
            measure("backup_create", lambda: cli("backup", "create", "--bucket", source,
                    "--app", "restore-drill/fixture", "--to", archive))
            if writer:
                during_create = len(acknowledgements) - before_create
                if not during_create:
                    raise RuntimeError("no durable write acknowledged during backup create")
                rows.append(("writes_acked_during_create", during_create, "count"))
            measure("backup_verify", lambda: cli("backup", "verify", "--from", archive))
            if objects(restored):
                raise RuntimeError("restore root is not empty")
            measure("backup_restore", lambda: cli("backup", "restore", "--from", archive,
                    "--app", "restore-drill/fixture", "--bucket", restored))
            # Fail closed for a non-fixture deploy, before starting any restored actor.
            components = [o for o in objects(restored) if o["Key"].endswith(".wasm")]
            if not components:
                raise RuntimeError("restore contains no deployed fixture")
            for obj in components:
                if not obj["Key"].endswith("/t.wasm"):
                    raise RuntimeError("drill accepts only the soak's t fixture, no front")
                dest = directory / "component.wasm"
                run(aws + ["get-object", "--bucket", bucket, "--key", obj["Key"], str(dest)])
                if dest.read_bytes() != fixture:
                    raise RuntimeError("archived component differs from the local soak fixture")
            cli("deploy", "--project", str(project), "--no-build", "--bucket", restored)
            addr, metrics = measure("restored_start", lambda: node(restored, "restored"))
            for route, floor in expected.items():
                actual = int(http(addr, route))
                if actual < floor:
                    raise RuntimeError(f"{route}: restored {actual}, acknowledged {floor}")
            rows.append(("actors_checked", len(expected), "count"))
            rows.append(("acknowledged_floor", sum(expected.values()), "count"))
            # These counters belong to this new node alone, not the backup CLI.
            # By operation and status, summed over the key families.
            requests = {}
            for line in http(metrics, "/metrics").splitlines():
                match = re.fullmatch(r'wasmkeep_bucket_requests_total\{([^}]*)\} (\d+)', line)
                if match:
                    label = dict(re.findall(r'(\w+)="([^"]*)"', match[1]))
                    series = f"restored_node/{label['operation']}/{label['status']}"
                    requests[series] = requests.get(series, 0) + int(match[2])
            rows.extend((series, count, "count") for series, count in requests.items())
            if writer:
                stop.set()
                writer.join()
                if errors or not acknowledgements:
                    raise RuntimeError(f"online writer failed or made no progress: {errors}")
                rows.append(("concurrent_writes_acked", len(acknowledgements), "count"))
            files_drill()
        except BaseException as error:
            failure = error
        finally:
            stop.set()
            if writer:
                writer.join(timeout=10)
            for child in reversed(children):
                child.terminate()
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
            for log in logs:
                log.close()
            if failure:
                for log in directory.glob("*.log"):
                    print(log.read_text(errors="replace")[-4000:])
            # Exact generated prefix, with a trailing slash: never source or bucket root.
            cleanup = ["aws", "--no-cli-pager"]
            if os.environ.get("AWS_ENDPOINT"):
                cleanup += ["--endpoint-url", os.environ["AWS_ENDPOINT"]]
            if owned:
                run(cleanup + ["s3", "rm", scratch + "/", "--recursive", "--only-show-errors"])
            if owned and objects(scratch):
                raise RuntimeError("scratch objects remain after cleanup")
    if failure:
        raise failure
    output = Path(args.output or f"bench/results/{time.strftime('%Y-%m-%d')}-restore-drill-{uuid.uuid4().hex[:8]}.csv")
    output.parent.mkdir(parents=True, exist_ok=True)
    commit = run(["git", "rev-parse", "HEAD"]).decode().strip()
    if subprocess.run(["git", "diff", "--quiet", "HEAD"], check=False).returncode:
        commit += "-dirty"
    with output.open("x", newline="") as handle:
        out = csv.writer(handle)
        out.writerow(["commit", "scope", "metric", "value", "unit"])
        out.writerows((commit, "soak" if args.source else "fixture", *row) for row in rows)
    print(f"restore drill passed; measurements: {output}")


if __name__ == "__main__":
    def interrupted(signum, _frame):
        raise RuntimeError(f"drill interrupted by signal {signum}")
    signal.signal(signal.SIGTERM, interrupted)
    main()
