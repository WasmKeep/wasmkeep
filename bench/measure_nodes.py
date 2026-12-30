"""Launch only local child processes. Each trial gets empty state."""
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import subprocess
import tempfile
import time
from urllib.parse import urlsplit

from measure_load import Gateway, get, request, require, write
from restart import free_port

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
SETTINGS = json.loads((HERE / "measure/settings.json").read_text())
GUESTS = ROOT / "target/measure-guests/wasm32-wasip2/release"
NULL = subprocess.DEVNULL


def native():
    binaries = list((HERE / "workerd/node_modules/@cloudflare").glob("workerd-*/bin/workerd"))
    require(len(binaries) == 1, "need one native workerd")
    return binaries[0]


def engine():
    return HERE / "rivet/node_modules/@rivetkit/engine-cli-linux-x64-musl/rivet-engine"


def celld():
    return ROOT / "target/celld" / ("v" + SETTINGS["celld"]) / "celld"


def versions(smoke, product=None):
    binary = ROOT / ("target/debug" if smoke else "target/release")
    wk = subprocess.check_output([binary / "wasmkeep", "--version"], text=True).strip()
    require(re.fullmatch(r"wasmkeep \d+\.\d+\.\d+(?:\+[0-9a-f]{12,})?", wk), "wrong build")
    result = {"wasmkeep": wk.split()[1].split("+")[0]}

    def installed(name, package):
        base = HERE / name
        pin = json.loads((base / "package.json").read_text())["dependencies"][package]
        lock = json.loads((base / "package-lock.json").read_text())
        module = json.loads((base / "node_modules" / package / "package.json").read_text())
        require(pin == module["version"] == lock["packages"]["node_modules/" + package]["version"]
                and re.fullmatch(r"\d+\.\d+\.\d+", pin), "check package pins")
        return pin

    if not smoke or product == "rivet":
        result["rivet"] = installed("rivet", "rivetkit")
        installed("rivet", "ws")
        require(subprocess.check_output([engine(), "--version"], text=True).strip()
                == "Rivet " + result["rivet"], "wrong engine")
    if not smoke or product == "workerd":
        result["workerd"] = installed("workerd", "workerd")
        wd = subprocess.check_output([native(), "--version"], text=True)
        require(result["workerd"].split(".")[1] in wd.replace("-", ""), "wrong workerd")
    if not smoke or product == "celld":
        cd = subprocess.check_output([celld(), "--version"], text=True)
        require(SETTINGS["celld"] in cd.split() or "v" + SETTINGS["celld"] in cd.split(),
                "wrong celld")
        result["celld"] = SETTINGS["celld"]
    return result


def build(smoke):
    subprocess.run(["bash", "bench/preflight.sh", "1024" if smoke else "4096"], check=True)
    subprocess.run(["cargo", "build", "--locked", "-p", "wasmkeep-cli", "-p", "wasmkeep-roomload",
                    "-p", "wasmkeep-ledgerload", "--target-dir", "target"] + ([] if smoke else ["--release"]), check=True)
    for guest in ("ledger", "room"):
        subprocess.run(["cargo", "build", "--locked", "--release", "--target", "wasm32-wasip2",
                        "--target-dir", "target/measure-guests", "--manifest-path",
                        f"bench/{guest}/Cargo.toml"], check=True)


# Seconds without a change in Rivet's partitions. A new engine splits one
# about three times a second.
SETTLED = 6


def addr(port):
    return f"127.0.0.1:{port}"


def placed(manifest, count):
    partitions = manifest["partitions"]
    if not partitions or manifest["stoppingWorkers"]:
        return False
    for part in partitions:
        replicas = part["replicaSet"]
        workers = {tuple(disk["worker_id"]) for disk in replicas["disks"]}
        # New partitions can have an empty alarm index. Only the disk grant
        # matters here. The actor request below tests application readiness.
        if (len(workers) != count or len(replicas["members"]) != count
                or replicas["phase"] != "Stable" or part["split"] or not part["maintainer"]):
            return False
    return True


class Nodes:
    def __init__(self, root, mode, case, smoke, env, bucket):
        self.root, self.mode, self.case = root, mode, case
        self.smoke, self.env, self.bucket = smoke, env, bucket
        self.bin = ROOT / ("target/debug" if smoke else "target/release")
        self.children = []
        self.apps = []
        self.key = secrets.token_hex(32)
        self.idle = SETTINGS["wake_options"][mode.split("-")[0]]
        if mode.startswith("celld"):
            project = root / "project"
            project.mkdir()
            shutil.copy(HERE / "measure/objects.mjs", project / "index.js")
            shutil.copy(HERE / "measure/wrangler.jsonc", project)
            subprocess.run([celld(), "deploy", project, *self.bucket_args()], env=env,
                           stdout=NULL, stderr=NULL, check=True, timeout=120)

    def bucket_args(self):
        return ["--bucket", self.bucket, "--endpoint", self.env["AWS_ENDPOINT"]]

    def launch(self):
        port = free_port()
        i = len(self.children)
        root = self.root / str(i)
        root.mkdir()
        env = self.env.copy()
        if self.mode.startswith("wasmkeep"):
            guest = "room" if self.case == "room" else "ledger"
            cmd = [self.bin / "wasmkeep", "serve", "--listen", addr(port),
                   "--actor", f"{guest}={GUESTS}/{guest}.wasm",
                   "--data-dir", "data", "--cache-dir", "cache"]
            if self.case == "wake":
                cmd += ["--idle-timeout-secs", str(self.idle["--idle-timeout-secs"])]
            if self.bucket:
                internal = addr(free_port())
                cmd += ["--bucket", self.bucket, "--node-id", f"n{i}",
                        "--advertise", "http://" + addr(port), "--cluster-listen", internal,
                        "--cluster-advertise", "https://" + internal]
        elif self.mode.startswith("celld"):
            cmd = [celld(), *self.bucket_args(), "--listen", addr(port)]
            env.update(CELLD_WATCH=str(root / "state"), CELLD_DURABILITY=self.mode.split("-")[1])
            if self.case == "failover":
                internal = addr(free_port())
                cmd += ["--internal-listen", internal, "--advertise", internal]
            if self.case == "wake":
                env["CELLD_IDLE_EVICT_S"] = str(self.idle["CELLD_IDLE_EVICT_S"])
            if i == 0:
                env["CELLD_READY_FLEET_GATE_MS"] = "0"
        elif self.mode.startswith("workerd"):
            config = (HERE / "measure/worker.capnp").read_text().replace(":PORT", f":{port}")
            (root / "config.capnp").write_text(config)
            (root / "do").mkdir()
            shutil.copy(HERE / "measure/objects.mjs", root)
            cmd = [native(), "serve", "config.capnp", "--experimental"]
            if self.bucket:
                env.update(WORKERD_CLUSTER_KEY=self.key, WORKERD_CLUSTER_BUCKET=self.bucket)
                cmd += ["--cluster-addr", addr(free_port())]
        else:
            require(self.mode.startswith("rivet"))
            cmd = self.rivet_engine(root, port, env)
            port = Gateway(port, self.key)
        self.launch_env = env
        child = subprocess.Popen(cmd, cwd=root, env=env, stdout=NULL, stderr=NULL)
        self.children.append(child)
        return port, child

    def rivet_engine(self, root, port, env):
        peer = free_port()
        (root / "log").mkdir()
        storage = dict(log_directory="./log")
        if self.bucket:
            url = urlsplit(self.bucket)
            primary = dict(s3=dict(bucket=url.netloc, prefix=url.path.lstrip("/"),
                                   region=env["AWS_REGION"], endpoint=env["AWS_ENDPOINT"]))
            for key in ("ACCESS_KEY_ID", "SECRET_ACCESS_KEY"):
                env["RIVET__OBJECT_STORAGE__PRIMARY__S3__" + key] = env["AWS_" + key]
        else:
            (root / "store").mkdir()
            primary = dict(file_system=dict(path="./store"))
            storage["auto_provision_partitions"] = 1
        config = dict(storage=storage, object_storage=dict(primary=primary),
                      guard=dict(host="127.0.0.1", port=port),
                      api_peer=dict(host="127.0.0.1", port=peer, advertise_address=addr(peer)),
                      metrics=dict(host="127.0.0.1", port=free_port()), telemetry=dict(enabled=False))
        (root / "engine.json").write_text(json.dumps(config))
        env.update(HOME=str(root), RIVET__AUTH__ADMIN_TOKEN=self.key)
        return [engine(), "--config", "engine.json"]

    def placement(self):
        # Do not start the app while the engine is still admitting workers.
        # The app can run out of registration attempts before the first grant.
        # A new engine then splits its one partition into many, and may refuse
        # a write meanwhile. Wait until their number has stood still.
        count = len(self.children)
        partitions, since = 0, time.monotonic()
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            require(all(p.poll() is None for p in self.children), "server exited")
            try:
                result = subprocess.run([engine(), "--config", "engine.json", "storage",
                                         "partition", "show"], cwd=self.root / "0",
                                        env=self.launch_env, stdout=subprocess.PIPE,
                                        stderr=NULL, timeout=5)
                shown = json.loads(result.stdout) if result.returncode == 0 else {}
                found = len(shown.get("partitions", ()))
                if not found or found != partitions or not placed(shown, count):
                    partitions, since = found, time.monotonic()
                elif time.monotonic() - since >= SETTLED:
                    return
            except subprocess.TimeoutExpired:
                pass
            time.sleep(2 if self.bucket else 1)
        raise ValueError("storage unavailable")

    def connected(self, port):
        # A working gateway may still route to the seed app alone.
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            conn = HTTPConnection("127.0.0.1", port.port, timeout=5)
            try:
                conn.request("GET", "/pools/default/nodes?namespace=default",
                             headers={"Authorization": "Bearer " + self.key})
                response = conn.getresponse()
                if response.status == 200:
                    nodes = json.load(response)["nodes"]
                    if len({n["key"] for n in nodes if n["connected"] and not n["stopping"]}) == 3:
                        return
            except (OSError, HTTPException):
                pass
            finally:
                conn.close()
            time.sleep(.25)
        raise ValueError("applications unavailable")

    def application(self, pair):
        port, child = pair
        root = self.root / str(self.children.index(child))
        env = dict(PATH=self.env["PATH"], HOME=str(root), RIVET_TOKEN=self.key,
                   RIVET_ENDPOINT="http://" + addr(port.port),
                   SLEEP_MS=str(self.idle["sleepTimeout"] if self.case == "wake" else 30000))
        if self.case == "room":
            port = free_port()
            env["PORT"] = str(port)
        app = subprocess.Popen(["node", HERE / "rivet/server.mjs"], cwd=root, env=env,
                               stdout=NULL, stderr=NULL)
        self.apps.append(app)
        return port, child

    def ready(self, pair):
        port, child = pair
        path = "room/durable-ready" if self.case == "room" else "ledger/ready/export"
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            require(child.poll() is None, "server exited")
            require(all(app.poll() is None for app in self.apps), "application exited")
            try:
                if request(port, path)[0] == 200:
                    return pair
            except OSError:
                pass
            time.sleep(.1)
        raise ValueError("server unavailable")

    def start(self):
        pair = self.launch()
        if isinstance(pair[0], Gateway):
            if self.bucket:
                # All disks must be present. Only the victim app may run the seed.
                self.peers = [self.launch(), self.launch()]
            self.placement()
            pair = self.application(pair)
        return self.ready(pair)

    def kill_owner(self):
        victims = self.children[:1] + self.apps[:1]
        require(all(p.poll() is None for p in victims), "victim exited")
        start = time.monotonic_ns()
        for p in victims:
            p.kill()
        for p in victims:
            require(p.wait(timeout=5) == -signal.SIGKILL, "kill failed")
        return start

    def check_disk(self):
        # Run outside the workload in a separate directory. Refuse an
        # in-memory development driver, even if it implements a save call.
        port, child = self.start()
        require(write(port, "check", "disk") == 1)
        self.kill_owner()
        self.apps.clear()
        self.children.clear()
        child = subprocess.Popen(child.args, cwd=self.root / "0",
                                 env=self.launch_env, stdout=NULL, stderr=NULL)
        self.children.append(child)
        pair = (port, child)
        if isinstance(port, Gateway):
            self.placement()
            pair = self.application(pair)
        self.ready(pair)
        require(get(port, "ledger/check/export") == "1 disk", "lost acknowledged write")

    def join_pair(self):
        if self.mode == "rivet-bucket":
            pair = [self.application(p) for p in self.peers]
            self.connected(pair[0][0])
        else:
            pair = [self.launch(), self.launch()]
        return [self.ready(node)[0] for node in pair]


@contextmanager
def trial(mode, case, smoke=False, fixture=None):
    env = dict(PATH=os.environ["PATH"])
    if smoke:
        env.update(RAYON_NUM_THREADS="1", TOKIO_WORKER_THREADS="1")
    bucket = None
    if not mode.endswith("-local"):
        if fixture:
            env.update(fixture)
            bucket = "s3://measure"
        else:
            for key in ("AWS_ENDPOINT", "AWS_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
                env[key] = os.environ[key]
            bucket = os.environ["WASMKEEP_COMPARE_BUCKET"]
        url = urlsplit(env["AWS_ENDPOINT"])
        require(url.scheme in ("http", "https") and url.hostname == "127.0.0.1"
                and url.port and url.netloc == addr(url.port), "local bucket only")
        require(bucket.startswith("s3://"), "need a scratch bucket")
        env.update(AWS_ENDPOINT_URL=env["AWS_ENDPOINT"], AWS_ALLOW_HTTP="true")
        bucket = "/".join((bucket.rstrip("/"), "measure-" + secrets.token_hex(12)))
    with tempfile.TemporaryDirectory(dir=ROOT / "target") as tmp:
        nodes = Nodes(Path(tmp), mode, case, smoke, env, bucket)
        try:
            yield nodes
            first = int(case == "failover")
            live = nodes.children[first:] + nodes.apps[first:]
            require(all(p.poll() is None for p in live), "server exited")
        finally:
            for child in nodes.apps + nodes.children:
                if child.poll() is None:
                    child.kill()
                child.wait()
